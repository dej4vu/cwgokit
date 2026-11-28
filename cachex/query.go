package cachex

import (
	"context"
	"crypto/md5" // #nosec G501 -- cache key hashing only, not used for security
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"gorm.io/gorm"

	"github.com/dej4vu/cwgokit/logx"
)

var orderFieldPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// normalizeOrder 校验并规范化排序字段，拒绝逗号、分号、括号等 SQL 语法片段。
func normalizeOrder(order []string) ([]string, error) {
	if len(order) == 0 {
		return nil, nil
	}
	normalized := make([]string, 0, len(order))
	for _, item := range order {
		parts := strings.Fields(item)
		if len(parts) == 0 || len(parts) > 2 {
			return nil, fmt.Errorf("invalid order %q: want \"field [ASC|DESC]\"", item)
		}
		if !orderFieldPattern.MatchString(parts[0]) {
			return nil, fmt.Errorf("invalid order field %q", parts[0])
		}
		if len(parts) == 1 {
			normalized = append(normalized, parts[0])
			continue
		}
		direction := strings.ToUpper(parts[1])
		if direction != "ASC" && direction != "DESC" {
			return nil, fmt.Errorf("invalid order direction %q in %q", parts[1], item)
		}
		normalized = append(normalized, parts[0]+" "+direction)
	}
	return normalized, nil
}

func (r *BaseCachedRepository[T, ID]) FindByCondition(ctx context.Context, cond QueryCond) ([]*T, error) {
	// 限制最大 limit（防止大查询）
	if cond.Limit > 1000 {
		return nil, fmt.Errorf("limit %d exceeds maximum allowed value 1000", cond.Limit)
	}

	order, err := normalizeOrder(cond.Order)
	if err != nil {
		return nil, err
	}
	cond.Order = order

	cacheKey := r.buildQueryKey(ctx, cond)

	val, err, _ := r.flight.Do(cacheKey, func() (any, error) {
		// 使用 WithoutCancel 避免首个并发请求的 ctx 超时/取消连带误杀其他共享等待者
		innerCtx := context.WithoutCancel(ctx)

		// 1. 查缓存（[]ID）
		data, err := r.redis.Get(innerCtx, cacheKey).Bytes()
		if err == nil {
			var ids []ID
			if json.Unmarshal(data, &ids) == nil {
				logx.Debugf("[Cache] hit query: %s", cacheKey)
				return r.FindByIDs(innerCtx, ids)
			}
		}

		// 2. 查数据库（只查 ID）
		var ids []ID
		query := r.db.WithContext(innerCtx).Model(new(T)).Select("id")

		if cond.Where != "" {
			query = query.Where(cond.Where, cond.Args...)
		}
		if len(cond.Order) > 0 {
			query = query.Order(strings.Join(cond.Order, ", "))
		}
		if cond.Limit > 0 {
			query = query.Limit(cond.Limit)
		}
		if cond.Offset > 0 {
			query = query.Offset(cond.Offset)
		}

		if err := query.Pluck("id", &ids).Error; err != nil {
			return nil, err
		}

		// 3. 防穿透（缓存空）
		data, _ = json.Marshal(ids)
		_ = r.redis.Set(innerCtx, cacheKey, data, r.config.DefaultTTL).Err()

		logx.Debugf("[Cache] miss query -> db: %s, ids=%v", cacheKey, ids)

		// 4. 查详情（走已有缓存体系）
		return r.FindByIDs(innerCtx, ids)
	})

	if err != nil {
		return nil, err
	}

	return val.([]*T), nil
}

func (r *BaseCachedRepository[T, ID]) FindOneByCondition(ctx context.Context, cond QueryCond) (*T, error) {
	cond.Limit = 1

	list, err := r.FindByCondition(ctx, cond)
	if err != nil {
		return nil, err
	}

	if len(list) == 0 {
		return nil, gorm.ErrRecordNotFound
	}

	return list[0], nil
}

func (r *BaseCachedRepository[T, ID]) buildQueryKey(ctx context.Context, cond QueryCond) string {
	prefix := "query"
	if r.config.Namespace != "" {
		prefix = r.config.Namespace + ":query"
	}
	return fmt.Sprintf("%s:%s:%s", prefix, r.queryVersion(ctx), r.queryHash(cond))
}

func (r *BaseCachedRepository[T, ID]) queryHash(cond QueryCond) string {
	raw := fmt.Sprintf("where:%s|args:%v|order:%s|limit:%d|offset:%d",
		cond.Where, cond.Args, cond.Order, cond.Limit, cond.Offset,
	)
	logx.Debugf("[Cache] buildQueryKey: %s", raw)

	return fmt.Sprintf("%x", md5.Sum([]byte(raw))) // #nosec G401 -- cache key hashing only
}

// queryVersionKey 是条件查询缓存版本的 key；写操作通过 INCR 让它自增，
// 从而一次性失效该仓库全部条件查询缓存。
func (r *BaseCachedRepository[T, ID]) queryVersionKey() string {
	if r.config.Namespace != "" {
		return r.config.Namespace + ":query:ver"
	}
	return "query:ver"
}

func (r *BaseCachedRepository[T, ID]) queryVersion(ctx context.Context) string {
	if r.redis == nil {
		return "0"
	}
	version, err := r.redis.Get(ctx, r.queryVersionKey()).Result()
	if err != nil {
		return "0"
	}
	return version
}

func (r *BaseCachedRepository[T, ID]) bumpQueryVersion(ctx context.Context) {
	if r.redis == nil {
		return
	}
	if err := r.redis.Incr(ctx, r.queryVersionKey()).Err(); err != nil {
		logx.Errorf("[Cache] bump query version failed, key=%s: %v", r.queryVersionKey(), err)
	}
}
