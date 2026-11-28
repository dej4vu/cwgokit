package cachex

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/bytedance/gg/goption"
	"github.com/sourcegraph/conc"

	"github.com/dej4vu/cwgokit/logx"
)

// 带关联的仓库与关联缓存管理器实现。
func (r *RefCachedRepository[T, ID, RefID]) FindListByRefID(ctx context.Context, refID RefID) ([]*T, error) {
	return r.refMgr.FindListByRefID(ctx, refID)
}

func (r *RefCachedRepository[T, ID, RefID]) FindListByRefIDs(ctx context.Context, refIDs []RefID) (map[RefID][]*T, error) {
	return r.refMgr.FindListByRefIDs(ctx, refIDs)
}

func (r *RefCachedRepository[T, ID, RefID]) InvalidateRefCache(ctx context.Context, refID RefID) error {
	return r.refMgr.InvalidateRefCache(ctx, refID)
}

func (r *RefCachedRepository[T, ID, RefID]) InvalidateRefBatch(ctx context.Context, refIDs []RefID) error {
	return r.refMgr.InvalidateRefBatch(ctx, refIDs)
}

// 重写Create方法，添加关联缓存失效逻辑
func (r *RefCachedRepository[T, ID, RefID]) Create(ctx context.Context, entity *T) error {
	tx := r.db.WithContext(ctx).Begin()

	// 创建记录
	if err := tx.Create(entity).Error; err != nil {
		tx.Rollback()
		return err
	}

	// 先提交事务，再失效缓存（Cache-Aside 标准顺序）
	if err := tx.Commit().Error; err != nil {
		return err
	}

	// 与 BaseCachedRepository.Create 一致：新建记录后清掉旧值与“不存在”哨兵。
	if err := r.InvalidateCache(ctx, r.getID(entity)); err != nil {
		logx.Errorf("[Cache] invalidate failed after create, id=%v: %v", r.getID(entity), err)
	}
	r.bumpQueryVersion(ctx)

	// 提交成功后失效关联缓存；失败只记日志，不影响写入结果（最终一致）
	if refID := r.refMgr.getRefID(entity); refID != goption.Nil[RefID]().Value() {
		if err := r.InvalidateRefCache(ctx, refID); err != nil {
			logx.Errorf("[Cache] invalidate ref failed after create, refID=%v: %v", refID, err)
		}
	}
	return nil
}

// 重写Update方法，添加关联缓存失效逻辑
func (r *RefCachedRepository[T, ID, RefID]) Update(ctx context.Context, id ID, entity *T) error {
	var oldEntity T
	if err := r.db.WithContext(ctx).
		Where("id = ?", id).
		First(&oldEntity).Error; err != nil {
		return err
	}

	tx := r.db.WithContext(ctx).Begin()

	// 全量覆盖，语义与 BaseCachedRepository.Update 保持一致。
	if err := tx.Model(entity).Where("id = ?", id).Omit("id").Select("*").Updates(entity).Error; err != nil {
		tx.Rollback()
		return err
	}

	// 先提交事务，再失效缓存（Cache-Aside 标准顺序）
	if err := tx.Commit().Error; err != nil {
		return err
	}

	// 提交成功后删实体缓存；失败只记日志，不影响写入结果（最终一致）
	if err := r.InvalidateCache(ctx, id); err != nil {
		logx.Errorf("[Cache] invalidate failed after update, id=%v: %v", id, err)
	}
	r.bumpQueryVersion(ctx)

	// 关联字段可能变化，旧关联与新关联的缓存都要失效。
	if refID := r.refMgr.getRefID(&oldEntity); refID != goption.Nil[RefID]().Value() {
		if err := r.InvalidateRefCache(ctx, refID); err != nil {
			logx.Errorf("[Cache] invalidate old ref failed after update, refID=%v: %v", refID, err)
		}
	}
	if refID := r.refMgr.getRefID(entity); refID != goption.Nil[RefID]().Value() {
		if err := r.InvalidateRefCache(ctx, refID); err != nil {
			logx.Errorf("[Cache] invalidate ref failed after update, refID=%v: %v", refID, err)
		}
	}
	return nil
}

// 重写Delete方法，添加关联缓存失效逻辑
func (r *RefCachedRepository[T, ID, RefID]) Delete(ctx context.Context, id ID) error {
	// 先查询记录，获取关联ID
	var entity T
	if err := r.db.WithContext(ctx).
		Where("id = ?", id).
		First(&entity).Error; err != nil {
		return err
	}

	tx := r.db.WithContext(ctx).Begin()

	// 删除记录
	if err := tx.Where("id = ?", id).Delete(&entity).Error; err != nil {
		tx.Rollback()
		return err
	}

	// 先提交事务，再失效缓存（Cache-Aside 标准顺序）
	if err := tx.Commit().Error; err != nil {
		return err
	}

	// 提交成功后删实体缓存；失败只记日志，不影响写入结果（最终一致）
	if err := r.InvalidateCache(ctx, id); err != nil {
		logx.Errorf("[Cache] invalidate failed after delete, id=%v: %v", id, err)
	}
	r.bumpQueryVersion(ctx)

	// 提交成功后失效关联缓存；失败只记日志，不影响写入结果（最终一致）
	if refID := r.refMgr.getRefID(&entity); refID != goption.Nil[RefID]().Value() {
		if err := r.InvalidateRefCache(ctx, refID); err != nil {
			logx.Errorf("[Cache] invalidate ref failed after delete, refID=%v: %v", refID, err)
		}
	}
	return nil
}

// 13. 关联缓存管理器实现
func (r *RefCacheManager[T, ID, RefID]) FindListByRefID(ctx context.Context, refID RefID) ([]*T, error) {
	// 构建缓存键
	cacheKey := r.buildRefCacheKey(refID)

	// 尝试从缓存获取
	data, err := r.redis.Get(ctx, cacheKey).Bytes()
	if err == nil {
		var childIDs []ID
		if err := json.Unmarshal(data, &childIDs); err == nil {
			// 获取子记录详情
			children, err := r.getChildrenByIDs(ctx, childIDs)
			if err == nil {
				// 打印日志时只显示前100个元素
				displayIDs := childIDs
				if len(childIDs) > 100 {
					displayIDs = childIDs[:100]
				}
				logx.Debugf("Cache hit ref: key %s, list: %v (total=%d)", cacheKey, displayIDs, len(childIDs))
				return children, nil
			}
		}
	}

	// 缓存未命中，从数据库查询
	children, err := r.fetchChildrenByRefID(ctx, refID)
	if err != nil {
		return nil, err
	}

	// 缓存结果
	if err := r.cacheChildrenByRefID(ctx, refID, children); err != nil {
		logx.Errorf("Cache set ref list failed: %v", err)
	}

	return children, nil
}

func (r *RefCacheManager[T, ID, RefID]) FindListByRefIDs(ctx context.Context, refIDs []RefID) (map[RefID][]*T, error) {
	if len(refIDs) == 0 {
		return make(map[RefID][]*T), nil
	}

	result := make(map[RefID][]*T)
	missingRefIDs := make([]RefID, 0)

	// 构建缓存键
	cacheKeys := make([]string, len(refIDs))
	for i, refID := range refIDs {
		cacheKeys[i] = r.buildRefCacheKey(refID)
	}

	// 批量获取缓存
	values, err := mgetValues(ctx, r.redis, cacheKeys, r.batchSize)
	if err != nil {
		return nil, err
	}

	// 处理缓存结果
	for i, val := range values {
		refID := refIDs[i]

		if val == nil {
			missingRefIDs = append(missingRefIDs, refID)
			continue
		}

		childIDs, ok := decodeCachedValue[[]ID](val)
		if !ok {
			missingRefIDs = append(missingRefIDs, refID)
			continue
		}
		children, err := r.getChildrenByIDs(ctx, childIDs)
		if err == nil {
			result[refID] = children
		} else {
			missingRefIDs = append(missingRefIDs, refID)
		}
	}

	// 处理未命中的refID
	if len(missingRefIDs) > 0 {
		// 从数据库批量查询
		refMap, err := r.fetchChildrenByRefIDs(ctx, missingRefIDs)
		if err != nil {
			return nil, err
		}

		// 合并结果并缓存
		wg := conc.NewWaitGroup()

		for refID, children := range refMap {
			result[refID] = children
			refID, children := refID, children
			// 异步缓存结果
			wg.Go(func() {
				if err := r.cacheChildrenByRefID(ctx, refID, children); err != nil {
					logx.Errorf("Cache set ref list failed: %v", err)
				}
			})
		}
		wg.WaitAndRecover()
	}

	return result, nil
}

func (r *RefCacheManager[T, ID, RefID]) fetchChildrenByRefID(ctx context.Context, refID RefID) ([]*T, error) {
	var result []*T
	batchSize := r.batchSize

	offset := 0
	totalLoaded := 0

	for {
		var children []T
		query := r.db.WithContext(ctx).
			Where(r.refField+" = ?", refID)

		// 如果指定了排序字段，则按该字段排序
		if r.orderField != "" {
			query = query.Order(r.orderField)
		}

		// 分批读取
		query = query.Limit(batchSize).Offset(offset)

		if err := query.Find(&children).Error; err != nil {
			return nil, err
		}

		// 如果没有数据了，退出循环
		if len(children) == 0 {
			break
		}

		// 转换为指针并添加到结果
		for i := range children {
			result = append(result, &children[i])
		}

		totalLoaded += len(children)
		offset += batchSize

		// 如果本次读取数量小于batchSize，说明已读完
		if len(children) < batchSize {
			break
		}
	}

	// 当分批读取时打印debug日志
	if totalLoaded > batchSize {
		logx.Debugf("[Cache] fetchChildrenByRefID: loaded %d children for refID %v in batches (batchSize=%d)",
			totalLoaded, refID, batchSize)
	}

	return result, nil
}

func (r *RefCacheManager[T, ID, RefID]) fetchChildrenByRefIDs(ctx context.Context, refIDs []RefID) (map[RefID][]*T, error) {
	if len(refIDs) == 0 {
		return make(map[RefID][]*T), nil
	}

	result := make(map[RefID][]*T)

	// 分批查询，避免IN查询性能问题
	batchSize := r.batchSize

	// 当需要分批时打印debug日志
	if len(refIDs) > batchSize {
		totalBatches := (len(refIDs) + batchSize - 1) / batchSize
		logx.Debugf("[Cache] fetchChildrenByRefIDs: splitting %d refIDs into %d batches (batchSize=%d)",
			len(refIDs), totalBatches, batchSize)
	}

	for i := 0; i < len(refIDs); i += batchSize {
		end := min(i+batchSize, len(refIDs))
		batchRefIDs := refIDs[i:end]

		var children []T
		query := r.db.WithContext(ctx).
			Where(r.refField+" IN ?", batchRefIDs)

		// 如果指定了排序字段，则按该字段和refID排序
		if r.orderField != "" {
			query = query.Order(r.refField + ", " + r.orderField)
		}

		if err := query.Find(&children).Error; err != nil {
			return nil, err
		}

		// 按refID分组，合并到结果中
		for j := range children {
			child := &children[j]
			refID := r.getRefID(child)
			result[refID] = append(result[refID], child)
		}
	}

	return result, nil
}

func (r *RefCacheManager[T, ID, RefID]) getChildrenByIDs(ctx context.Context, childIDs []ID) ([]*T, error) {
	if len(childIDs) == 0 {
		return []*T{}, nil
	}

	batchSize := r.batchSize

	// 分批构建 keys
	keys := make([]string, len(childIDs))
	for i, id := range childIDs {
		keys[i] = r.childKeyFunc(id)
	}

	// 分批执行 MGET，避免单次操作过大
	if len(keys) > batchSize {
		totalBatches := (len(keys) + batchSize - 1) / batchSize
		logx.Debugf("[Cache] getChildrenByIDs: splitting %d keys into %d batches (batchSize=%d)",
			len(keys), totalBatches, batchSize)
	}
	allValues, err := mgetValues(ctx, r.redis, keys, batchSize)
	if err != nil {
		return nil, err
	}

	// 按照childIDs顺序构建结果，记录缺失的位置
	result := make([]*T, 0, len(childIDs))
	missingMap := make(map[int]ID)

	for i, val := range allValues {
		if val == nil {
			missingMap[i] = childIDs[i]
			continue
		}

		child, ok := decodeCachedValue[T](val)
		if !ok {
			missingMap[i] = childIDs[i]
			continue
		}
		result = append(result, &child)
	}

	// 如果有缺失，分批从数据库查询
	if len(missingMap) > 0 {
		missingIDs := make([]ID, 0, len(missingMap))
		for _, id := range missingMap {
			missingIDs = append(missingIDs, id)
		}

		// 分批查询数据库
		var allDbChildren []T
		if len(missingIDs) > batchSize {
			totalBatches := (len(missingIDs) + batchSize - 1) / batchSize
			logx.Debugf("[Cache] getChildrenByIDs: splitting %d missing IDs into %d DB batches (batchSize=%d)",
				len(missingIDs), totalBatches, batchSize)
		}

		for i := 0; i < len(missingIDs); i += batchSize {
			end := min(i+batchSize, len(missingIDs))
			batchIDs := missingIDs[i:end]

			var dbChildren []T
			if err := r.db.WithContext(ctx).
				Where("id IN ?", batchIDs).
				Find(&dbChildren).Error; err != nil {
				return nil, err
			}

			allDbChildren = append(allDbChildren, dbChildren...)
		}

		// 构建ID到记录的映射
		childMap := make(map[ID]*T)
		for i := range allDbChildren {
			child := &allDbChildren[i]
			childMap[r.getChildID(child)] = child
		}

		// 按原始顺序重建结果
		finalResult := make([]*T, len(childIDs))
		resultIdx := 0

		for i, childID := range childIDs {
			if _, ok := missingMap[i]; ok {
				// 这个是缺失的
				if child, found := childMap[childID]; found {
					finalResult[i] = child
				}
			} else {
				// 这个是已缓存的
				if resultIdx < len(result) {
					finalResult[i] = result[resultIdx]
					resultIdx++
				}
			}
		}

		// 过滤掉nil值
		filtered := make([]*T, 0, len(finalResult))
		for _, child := range finalResult {
			if child != nil {
				filtered = append(filtered, child)
			}
		}

		result = filtered

		// 分批缓存新查询的记录
		if len(allDbChildren) > 0 {
			pipe := r.redis.Pipeline()
			for i := range allDbChildren {
				child := &allDbChildren[i]
				key := r.childKeyFunc(r.getChildID(child))
				data, _ := json.Marshal(child)
				pipe.Set(ctx, key, data, r.ttl)
			}
			if _, err := pipe.Exec(ctx); err != nil {
				logx.Errorf("Cache set child records failed: %v", err)
			}
		}
	}

	return result, nil
}

func (r *RefCacheManager[T, ID, RefID]) cacheChildrenByRefID(ctx context.Context, refID RefID, children []*T) error {
	if len(children) == 0 {
		// 缓存空列表
		data, _ := json.Marshal([]ID{})
		cacheKey := r.buildRefCacheKey(refID)
		// 日志记录缓存空列表操作
		logx.Debugf("Cache set ref empty list: %s", cacheKey)
		return r.redis.Set(ctx, cacheKey, data, r.ttl).Err()
	}

	// 提取子ID
	childIDs := make([]ID, len(children))
	for i, child := range children {
		childIDs[i] = r.getChildID(child)
	}

	// 缓存
	data, err := json.Marshal(childIDs)
	if err != nil {
		return err
	}

	cacheKey := r.buildRefCacheKey(refID)
	logx.Debugf("Cache set ref list: %s", cacheKey)
	return r.redis.Set(ctx, cacheKey, data, r.ttl).Err()
}

func (r *RefCacheManager[T, ID, RefID]) buildRefCacheKey(refID RefID) string {
	return fmt.Sprintf("%s:%v:children", r.refPrefix, refID)
}

func (r *RefCacheManager[T, ID, RefID]) InvalidateRefCache(ctx context.Context, refID RefID) error {
	cacheKey := r.buildRefCacheKey(refID)

	// 先获取 childIDs，再删除 Child Cache，避免内存泄漏
	val, err := r.redis.Get(ctx, cacheKey).Result()
	if err == nil {
		var childIDs []ID
		if err := json.Unmarshal([]byte(val), &childIDs); err == nil && len(childIDs) > 0 {
			keys := make([]string, len(childIDs))
			for i, id := range childIDs {
				keys[i] = r.childKeyFunc(id)
			}
			// 批量删除 Child Cache
			if err := r.redis.Del(ctx, keys...).Err(); err != nil {
				logx.Errorf("Failed to delete child cache: %v", err)
			}
			logx.Debugf("Cache delete child list: %v", keys)
		}
	}

	// 删除 Ref Cache
	logx.Debugf("Cache delete ref list: %s", cacheKey)
	return r.redis.Del(ctx, cacheKey).Err()
}

func (r *RefCacheManager[T, ID, RefID]) InvalidateRefBatch(ctx context.Context, refIDs []RefID) error {
	if len(refIDs) == 0 {
		return nil
	}

	for _, refID := range refIDs {
		if err := r.InvalidateRefCache(ctx, refID); err != nil {
			// 记录错误但继续处理其他 refID
			logx.Errorf("Failed to invalidate ref cache for refID %v: %v", refID, err)
		}
	}
	return nil
}
