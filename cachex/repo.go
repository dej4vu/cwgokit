package cachex

import (
	"context"
	"errors"
	"fmt"

	"github.com/dej4vu/cwgokit/logx"
)

func (r *BaseCachedRepository[T, ID]) FindByID(ctx context.Context, id ID) (*T, error) {
	key := r.keyFunc(id)

	val, err, _ := r.flight.Do(fmt.Sprintf("id:%v", id), func() (any, error) {
		// 使用 WithoutCancel 避免首个并发请求的 ctx 超时/取消连带误杀其他共享等待者
		return r.loader.getByID(context.WithoutCancel(ctx), id, key)
	})

	if err != nil {
		return nil, err
	}
	return val.(*T), nil
}

func (r *BaseCachedRepository[T, ID]) FindByIDs(ctx context.Context, ids []ID) ([]*T, error) {
	if len(ids) == 0 {
		return []*T{}, nil
	}

	uniqueIDs := r.deduplicate(ids)
	resultMap, err := r.loader.loadBatch(ctx, uniqueIDs, r.fetchFromDB)
	if err != nil {
		return nil, err
	}

	// 按原始顺序返回
	results := make([]*T, 0, len(ids))
	for _, id := range ids {
		if item, ok := resultMap[id]; ok && item != nil {
			results = append(results, item)
		}
	}

	return results, nil
}

func (r *BaseCachedRepository[T, ID]) deduplicate(ids []ID) []ID {
	seen := make(map[ID]bool)
	result := make([]ID, 0, len(ids))
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			result = append(result, id)
		}
	}
	return result
}

func (r *BaseCachedRepository[T, ID]) fetchFromDB(ctx context.Context, ids []ID) (map[ID]*T, error) {
	result := make(map[ID]*T)
	batchSize := r.config.BatchSize

	if len(ids) > batchSize {
		totalBatches := (len(ids) + batchSize - 1) / batchSize
		logx.Debugf("[Cache] fetchFromDB: splitting %d IDs into %d batches (batchSize=%d)",
			len(ids), totalBatches, batchSize)
	}

	for i := 0; i < len(ids); i += batchSize {
		end := min(i+batchSize, len(ids))
		batchIDs := ids[i:end]

		var items []*T
		if err := r.db.WithContext(ctx).
			Where("id IN ?", batchIDs).
			Find(&items).Error; err != nil {
			return nil, err
		}

		for i := range items {
			item := items[i]
			result[r.getID(item)] = item
		}
	}

	return result, nil
}

func (r *BaseCachedRepository[T, ID]) Create(ctx context.Context, entity *T) error {
	tx := r.db.WithContext(ctx).Begin()
	if err := tx.Create(entity).Error; err != nil {
		tx.Rollback()
		return err
	}
	if err := tx.Commit().Error; err != nil {
		return err
	}

	// 清掉可能存在的旧值或“不存在”哨兵，避免新建记录被旧缓存遮蔽。
	if err := r.InvalidateCache(ctx, r.getID(entity)); err != nil {
		logx.Errorf("[Cache] invalidate failed after create, id=%v: %v", r.getID(entity), err)
	}
	r.bumpQueryVersion(ctx)
	return nil
}

func (r *BaseCachedRepository[T, ID]) Update(ctx context.Context, id ID, entity *T) error {
	tx := r.db.WithContext(ctx).Begin()

	// 全量覆盖：Select("*") 让零值字段也参与更新，符合“entity 即真相”的语义。
	// 主键由 id 参数指定，Omit 防止实体里为零值的主键把行改坏。
	if err := tx.Model(entity).Where("id = ?", id).Omit("id").Select("*").Updates(entity).Error; err != nil {
		tx.Rollback()
		return err
	}

	// 先提交事务，再失效缓存（Cache-Aside 标准顺序）
	if err := tx.Commit().Error; err != nil {
		return err
	}

	if err := r.InvalidateCache(ctx, id); err != nil {
		logx.Errorf("[Cache] invalidate failed after update, id=%v: %v", id, err)
	}
	r.bumpQueryVersion(ctx)
	return nil
}

// UpdateFields 只更新 map 中给出的列，适合局部更新；零值列可以显式写入。
func (r *BaseCachedRepository[T, ID]) UpdateFields(ctx context.Context, id ID, fields map[string]any) error {
	if len(fields) == 0 {
		return errors.New("cachex: no fields to update")
	}

	tx := r.db.WithContext(ctx).Begin()
	if err := tx.Model(new(T)).Where("id = ?", id).Updates(fields).Error; err != nil {
		tx.Rollback()
		return err
	}
	if err := tx.Commit().Error; err != nil {
		return err
	}

	if err := r.InvalidateCache(ctx, id); err != nil {
		logx.Errorf("[Cache] invalidate failed after update fields, id=%v: %v", id, err)
	}
	r.bumpQueryVersion(ctx)
	return nil
}

func (r *BaseCachedRepository[T, ID]) Delete(ctx context.Context, id ID) error {
	var entity T
	if err := r.db.WithContext(ctx).
		Where("id = ?", id).
		First(&entity).Error; err != nil {
		return err
	}

	tx := r.db.WithContext(ctx).Begin()
	if err := tx.Where("id = ?", id).Delete(&entity).Error; err != nil {
		tx.Rollback()
		return err
	}

	if err := tx.Commit().Error; err != nil {
		return err
	}

	if err := r.InvalidateCache(ctx, id); err != nil {
		logx.Errorf("[Cache] invalidate failed after delete, id=%v: %v", id, err)
	}
	r.bumpQueryVersion(ctx)
	return nil
}

func (r *BaseCachedRepository[T, ID]) InvalidateCache(ctx context.Context, id ID) error {
	key := r.keyFunc(id)
	logx.Debugf("[Cache] delete: %s", key)
	return r.redis.Del(ctx, key).Err()
}

func (r *BaseCachedRepository[T, ID]) InvalidateBatch(ctx context.Context, ids []ID) error {
	if len(ids) == 0 {
		return nil
	}

	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = r.keyFunc(id)
	}

	if err := r.redis.Del(ctx, keys...).Err(); err != nil {
		return err
	}
	displayKeys := keys
	if len(keys) > 100 {
		displayKeys = keys[:100]
	}
	logx.Debugf("[Cache] delete batch: %v (total=%d)", displayKeys, len(keys))

	return nil
}
