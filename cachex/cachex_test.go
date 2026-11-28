package cachex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/singleflight"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// 测试实体类型
type TestEntity struct {
	ID    int64  `gorm:"primaryKey"`
	Name  string `gorm:"column:name"`
	RefID int64  `gorm:"column:ref_id"` // 关联字段
}

type TestEntityWithOrder struct {
	ID       int64  `gorm:"primaryKey"`
	Name     string `gorm:"column:name"`
	RefID    int64  `gorm:"column:ref_id"`
	OrderNum int    `gorm:"column:order_num"`
}

// 测试辅助函数
func setupTestRedis(t *testing.T) *miniredis.Miniredis {
	t.Helper()
	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(func() {
		mr.Close()
	})
	return mr
}

func setupTestRedisClient(t *testing.T, mr *miniredis.Miniredis) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})
	t.Cleanup(func() {
		client.Close()
	})
	return client
}

func setupTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open("file:test?mode=memory&cache=shared"), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	require.NoError(t, err)

	// 创建表
	err = db.AutoMigrate(&TestEntity{}, &TestEntityWithOrder{})
	require.NoError(t, err)

	t.Cleanup(func() {
		// 清理数据库连接
		sqlDB, _ := db.DB()
		if sqlDB != nil {
			sqlDB.Close()
		}
	})

	return db
}

func keyFunc(id int64) string {
	return fmt.Sprintf("test:entity:%d", id)
}

func getID(e *TestEntity) int64 {
	return e.ID
}

func getRefID(e *TestEntity) int64 {
	return e.RefID
}

func getChildID(e *TestEntity) int64 {
	return e.ID
}

// 辅助函数：检查缓存是否存在
func cacheExists(mr *miniredis.Miniredis, key string) bool {
	_, err := mr.Get(key)
	return err == nil
}

// =====================================================
// BatchLoader 测试
// =====================================================

func TestBatchLoader_getByID_CacheHit(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备测试数据
	entity := &TestEntity{ID: 1, Name: "test1", RefID: 100}
	data, err := json.Marshal(entity)
	require.NoError(t, err)

	// 设置缓存
	key := keyFunc(1)
	mr.Set(key, string(data))

	// 创建 BatchLoader
	loader := &BatchLoader[TestEntity, int64]{
		db:          db,
		redis:       client,
		keyFunc:     keyFunc,
		ttl:         10 * time.Minute,
		batchSize:   100,
		flightGroup: &singleflight.Group{},
	}

	// 测试缓存命中
	ctx := context.Background()
	result, err := loader.getByID(ctx, 1, key)
	require.NoError(t, err)
	assert.Equal(t, entity.ID, result.ID)
	assert.Equal(t, entity.Name, result.Name)
}

func TestBatchLoader_getByID_CacheMiss(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据库数据
	entity := &TestEntity{ID: 1, Name: "test1", RefID: 100}
	require.NoError(t, db.Create(entity).Error)

	// 创建 BatchLoader
	loader := &BatchLoader[TestEntity, int64]{
		db:          db,
		redis:       client,
		keyFunc:     keyFunc,
		ttl:         10 * time.Minute,
		batchSize:   100,
		flightGroup: &singleflight.Group{},
	}

	// 测试缓存未命中
	ctx := context.Background()
	key := keyFunc(1)
	result, err := loader.getByID(ctx, 1, key)
	require.NoError(t, err)
	assert.Equal(t, entity.ID, result.ID)
	assert.Equal(t, entity.Name, result.Name)

	// 验证缓存已设置
	assert.True(t, cacheExists(mr, key))
}

func TestBatchLoader_getByID_NotFound(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 创建 BatchLoader
	loader := &BatchLoader[TestEntity, int64]{
		db:          db,
		redis:       client,
		keyFunc:     keyFunc,
		ttl:         10 * time.Minute,
		batchSize:   100,
		flightGroup: &singleflight.Group{},
	}

	// 测试不存在的记录
	ctx := context.Background()
	key := keyFunc(999)
	result, err := loader.getByID(ctx, 999, key)
	assert.Error(t, err)
	assert.Nil(t, result)
	assert.Equal(t, gorm.ErrRecordNotFound, err)
}

func TestBatchLoader_getByID_NotFound_Sentinel(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	dbCallCount := 0
	// 用一个计数器包装 DB，验证第二次是否真的走了缓存
	// 直接用 loader，通过检查哨兵 key 是否存在来验证
	loader := &BatchLoader[TestEntity, int64]{
		db:          db,
		redis:       client,
		keyFunc:     keyFunc,
		ttl:         10 * time.Minute,
		batchSize:   100,
		flightGroup: &singleflight.Group{},
	}

	ctx := context.Background()
	key := keyFunc(9999)

	// 第一次查询：DB 不存在，应写入哨兵
	result, err := loader.getByID(ctx, 9999, key)
	dbCallCount++
	assert.Error(t, err)
	assert.Nil(t, result)
	assert.ErrorIs(t, err, gorm.ErrRecordNotFound)

	// 验证哨兵已写入 Redis
	sentinel, redisErr := mr.Get(key)
	require.NoError(t, redisErr)
	assert.Equal(t, notFoundSentinel, sentinel)

	// 验证哨兵 TTL 为原始 TTL 的一半（5分钟）
	assert.InDelta(t, float64(5*time.Minute), float64(mr.TTL(key)), float64(time.Second))

	// 第二次查询：应命中哨兵，不再查 DB
	result2, err2 := loader.getByID(ctx, 9999, key)
	assert.Error(t, err2)
	assert.Nil(t, result2)
	assert.ErrorIs(t, err2, gorm.ErrRecordNotFound)
	_ = dbCallCount // 无法直接 mock DB，通过哨兵存在+返回正确错误验证行为
}

func TestBatchLoader_setCache(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	loader := &BatchLoader[TestEntity, int64]{
		db:      nil,
		redis:   client,
		keyFunc: keyFunc,
		ttl:     10 * time.Minute,
	}

	entity := &TestEntity{ID: 1, Name: "test1", RefID: 100}
	ctx := context.Background()
	key := keyFunc(1)

	err := loader.setCache(ctx, key, entity)
	require.NoError(t, err)

	// 验证缓存已设置
	assert.True(t, cacheExists(mr, key))

	// 验证 TTL
	assert.True(t, mr.TTL(key) > 0)
}

func TestBatchLoader_loadBatch_AllHit(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备测试数据并设置缓存
	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
		{ID: 2, Name: "test2", RefID: 100},
		{ID: 3, Name: "test3", RefID: 100},
	}

	for _, e := range entities {
		data, _ := json.Marshal(e)
		mr.Set(keyFunc(e.ID), string(data))
	}

	loader := &BatchLoader[TestEntity, int64]{
		db:          db,
		redis:       client,
		keyFunc:     keyFunc,
		ttl:         10 * time.Minute,
		batchSize:   100,
		flightGroup: &singleflight.Group{},
	}

	fetchFunc := func(ctx context.Context, ids []int64) (map[int64]*TestEntity, error) {
		result := make(map[int64]*TestEntity)
		for _, id := range ids {
			result[id] = &TestEntity{ID: id, Name: fmt.Sprintf("db_%d", id), RefID: 100}
		}
		return result, nil
	}

	ctx := context.Background()
	result, err := loader.loadBatch(ctx, []int64{1, 2, 3}, fetchFunc)
	require.NoError(t, err)
	assert.Len(t, result, 3)
	assert.Equal(t, "test1", result[1].Name)
	assert.Equal(t, "test2", result[2].Name)
	assert.Equal(t, "test3", result[3].Name)
}

func TestBatchLoader_loadBatch_PartialMiss(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 只设置部分缓存
	entities := []*TestEntity{
		{ID: 1, Name: "cached1", RefID: 100},
	}

	for _, e := range entities {
		data, _ := json.Marshal(e)
		mr.Set(keyFunc(e.ID), string(data))
	}

	// 数据库中有所有数据
	for i := 1; i <= 3; i++ {
		require.NoError(t, db.Create(&TestEntity{ID: int64(i), Name: fmt.Sprintf("db_%d", i), RefID: 100}).Error)
	}

	loader := &BatchLoader[TestEntity, int64]{
		db:          db,
		redis:       client,
		keyFunc:     keyFunc,
		ttl:         10 * time.Minute,
		batchSize:   100,
		flightGroup: &singleflight.Group{},
	}

	fetchFunc := func(ctx context.Context, ids []int64) (map[int64]*TestEntity, error) {
		var items []TestEntity
		if err := db.WithContext(ctx).Where("id IN ?", ids).Find(&items).Error; err != nil {
			return nil, err
		}
		result := make(map[int64]*TestEntity)
		for i := range items {
			result[items[i].ID] = &items[i]
		}
		return result, nil
	}

	ctx := context.Background()
	result, err := loader.loadBatch(ctx, []int64{1, 2, 3}, fetchFunc)
	require.NoError(t, err)
	assert.Len(t, result, 3)
	// 缓存命中的数据
	assert.Equal(t, "cached1", result[1].Name)
	// 从数据库加载的数据
	assert.Equal(t, "db_2", result[2].Name)
	assert.Equal(t, "db_3", result[3].Name)
}

func TestBatchLoader_loadBatch_EmptyIDs(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	loader := &BatchLoader[TestEntity, int64]{
		redis:       client,
		keyFunc:     keyFunc,
		ttl:         10 * time.Minute,
		flightGroup: &singleflight.Group{},
	}

	fetchFunc := func(ctx context.Context, ids []int64) (map[int64]*TestEntity, error) {
		return nil, nil
	}

	ctx := context.Background()
	result, err := loader.loadBatch(ctx, []int64{}, fetchFunc)
	require.NoError(t, err)
	assert.Empty(t, result)
}

func TestBatchLoader_batchSetCache(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	loader := &BatchLoader[TestEntity, int64]{
		redis:   client,
		keyFunc: keyFunc,
		ttl:     10 * time.Minute,
	}

	items := map[int64]*TestEntity{
		1: {ID: 1, Name: "test1", RefID: 100},
		2: {ID: 2, Name: "test2", RefID: 100},
		3: {ID: 3, Name: "test3", RefID: 100},
	}

	ctx := context.Background()
	err := loader.batchSetCache(ctx, items)
	require.NoError(t, err)

	// 验证所有缓存已设置
	for id := range items {
		assert.True(t, cacheExists(mr, keyFunc(id)))
	}
}

func TestBatchLoader_buildBatchKey(t *testing.T) {
	loader := &BatchLoader[TestEntity, int64]{
		keyFunc: keyFunc,
	}

	// 测试相同 ID 顺序不同生成相同 key
	key1 := loader.buildBatchKey([]int64{1, 2, 3})
	key2 := loader.buildBatchKey([]int64{3, 2, 1})
	assert.Equal(t, key1, key2)

	// 验证 key 格式
	assert.True(t, strings.HasPrefix(key1, "batch:"))

	// 测试单个 ID
	key3 := loader.buildBatchKey([]int64{1})
	assert.Contains(t, key3, keyFunc(1))
}

// =====================================================
// BaseCachedRepository 测试
// =====================================================

func TestNewBaseCachedRepository(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	config := CacheConfig{
		DefaultTTL: 5 * time.Minute,
		BatchSize:  50,
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		config,
	)

	assert.NotNil(t, repo)
	assert.NotNil(t, repo.loader)
	assert.Equal(t, 50, repo.config.BatchSize)
	assert.Equal(t, 5*time.Minute, repo.config.DefaultTTL)
}

func TestNewBaseCachedRepository_DefaultConfig(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 空配置，使用默认值
	config := CacheConfig{}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		config,
	)

	assert.Equal(t, 1000, repo.config.BatchSize)
	assert.Equal(t, 10*time.Minute, repo.config.DefaultTTL)
}

func TestBaseCachedRepository_FindByID(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据库数据
	entity := &TestEntity{ID: 1, Name: "test1", RefID: 100}
	require.NoError(t, db.Create(entity).Error)

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	ctx := context.Background()
	result, err := repo.FindByID(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, entity.ID, result.ID)
	assert.Equal(t, entity.Name, result.Name)

	// 验证缓存已设置
	assert.True(t, cacheExists(mr, keyFunc(1)))
}

func TestBaseCachedRepository_FindByIDs(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据库数据
	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
		{ID: 2, Name: "test2", RefID: 100},
		{ID: 3, Name: "test3", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	ctx := context.Background()
	results, err := repo.FindByIDs(ctx, []int64{1, 2, 3})
	require.NoError(t, err)
	assert.Len(t, results, 3)
	assert.Equal(t, "test1", results[0].Name)
	assert.Equal(t, "test2", results[1].Name)
	assert.Equal(t, "test3", results[2].Name)
}

func TestBaseCachedRepository_FindByIDs_Empty(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{},
	)

	ctx := context.Background()
	results, err := repo.FindByIDs(ctx, []int64{})
	require.NoError(t, err)
	assert.Empty(t, results)
}

func TestBaseCachedRepository_FindByIDs_Deduplicate(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据库数据
	require.NoError(t, db.Create(&TestEntity{ID: 1, Name: "test1", RefID: 100}).Error)

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{},
	)

	ctx := context.Background()
	// 传入重复 ID
	results, err := repo.FindByIDs(ctx, []int64{1, 1, 1})
	require.NoError(t, err)
	assert.Len(t, results, 3)
	// 所有结果都应该相同
	assert.Equal(t, "test1", results[0].Name)
	assert.Equal(t, "test1", results[1].Name)
	assert.Equal(t, "test1", results[2].Name)
}

func TestBaseCachedRepository_deduplicate(t *testing.T) {
	repo := &BaseCachedRepository[TestEntity, int64]{}

	tests := []struct {
		name     string
		input    []int64
		expected []int64
	}{
		{"empty", []int64{}, []int64{}},
		{"single", []int64{1}, []int64{1}},
		{"no duplicates", []int64{1, 2, 3}, []int64{1, 2, 3}},
		{"with duplicates", []int64{1, 2, 1, 3, 2}, []int64{1, 2, 3}},
		{"all same", []int64{1, 1, 1}, []int64{1}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := repo.deduplicate(tt.input)
			// 验证去重后元素唯一
			seen := make(map[int64]bool)
			for _, id := range result {
				assert.False(t, seen[id], "duplicate found in result")
				seen[id] = true
			}
			// 验证结果包含所有唯一元素
			assert.Len(t, result, len(tt.expected))
		})
	}
}

func TestBaseCachedRepository_Create(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{},
	)

	ctx := context.Background()
	entity := &TestEntity{Name: "new_entity", RefID: 100}
	err := repo.Create(ctx, entity)
	require.NoError(t, err)
	assert.NotZero(t, entity.ID) // ID 应该被自动设置

	// 验证数据库中有记录
	var count int64
	db.Model(&TestEntity{}).Count(&count)
	assert.Equal(t, int64(1), count)
}

func TestBaseCachedRepository_Update(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据
	entity := &TestEntity{ID: 1, Name: "original", RefID: 100}
	require.NoError(t, db.Create(entity).Error)

	// 设置缓存
	data, _ := json.Marshal(entity)
	mr.Set(keyFunc(1), string(data))

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{},
	)

	ctx := context.Background()
	// 更新实体
	updatedEntity := &TestEntity{ID: 1, Name: "updated", RefID: 100}
	err := repo.Update(ctx, 1, updatedEntity)
	require.NoError(t, err)

	// 验证数据库已更新
	var dbEntity TestEntity
	require.NoError(t, db.First(&dbEntity, 1).Error)
	assert.Equal(t, "updated", dbEntity.Name)

	// 验证缓存已失效
	assert.False(t, cacheExists(mr, keyFunc(1)))
}

func TestBaseCachedRepository_Delete(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据
	entity := &TestEntity{ID: 1, Name: "to_delete", RefID: 100}
	require.NoError(t, db.Create(entity).Error)

	// 设置缓存
	data, _ := json.Marshal(entity)
	mr.Set(keyFunc(1), string(data))

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{},
	)

	ctx := context.Background()
	err := repo.Delete(ctx, 1)
	require.NoError(t, err)

	// 验证数据库已删除
	var dbEntity TestEntity
	err = db.First(&dbEntity, 1).Error
	assert.Error(t, err)
	assert.Equal(t, gorm.ErrRecordNotFound, err)

	// 验证缓存已失效
	assert.False(t, cacheExists(mr, keyFunc(1)))
}

func TestBaseCachedRepository_Delete_NotFound(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{},
	)

	ctx := context.Background()
	err := repo.Delete(ctx, 999)
	assert.Error(t, err)
	assert.Equal(t, gorm.ErrRecordNotFound, err)
}

func TestBaseCachedRepository_InvalidateCache(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	// 设置缓存
	entity := &TestEntity{ID: 1, Name: "test", RefID: 100}
	data, _ := json.Marshal(entity)
	mr.Set(keyFunc(1), string(data))

	repo := &BaseCachedRepository[TestEntity, int64]{
		redis:   client,
		keyFunc: keyFunc,
	}

	ctx := context.Background()
	err := repo.InvalidateCache(ctx, 1)
	require.NoError(t, err)

	// 验证缓存已删除
	assert.False(t, cacheExists(mr, keyFunc(1)))
}

func TestBaseCachedRepository_InvalidateBatch(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	// 设置多个缓存
	for i := 1; i <= 3; i++ {
		entity := &TestEntity{ID: int64(i), Name: fmt.Sprintf("test%d", i), RefID: 100}
		data, _ := json.Marshal(entity)
		mr.Set(keyFunc(int64(i)), string(data))
	}

	repo := &BaseCachedRepository[TestEntity, int64]{
		redis:   client,
		keyFunc: keyFunc,
	}

	ctx := context.Background()
	err := repo.InvalidateBatch(ctx, []int64{1, 2, 3})
	require.NoError(t, err)

	// 验证所有缓存已删除
	for i := 1; i <= 3; i++ {
		assert.False(t, cacheExists(mr, keyFunc(int64(i))))
	}
}

func TestBaseCachedRepository_InvalidateBatch_Empty(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	repo := &BaseCachedRepository[TestEntity, int64]{
		redis:   client,
		keyFunc: keyFunc,
	}

	ctx := context.Background()
	err := repo.InvalidateBatch(ctx, []int64{})
	require.NoError(t, err)
}

func TestBaseCachedRepository_fetchFromDB(t *testing.T) {
	db := setupTestDB(t)

	// 准备数据
	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
		{ID: 2, Name: "test2", RefID: 100},
		{ID: 3, Name: "test3", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		nil,
		keyFunc,
		getID,
		CacheConfig{},
	)

	ctx := context.Background()
	result, err := repo.fetchFromDB(ctx, []int64{1, 2, 3})
	require.NoError(t, err)
	assert.Len(t, result, 3)
	assert.Equal(t, "test1", result[1].Name)
	assert.Equal(t, "test2", result[2].Name)
	assert.Equal(t, "test3", result[3].Name)
}

// =====================================================
// RefCacheManager 测试
// =====================================================

func TestRefCacheManager_FindListByRefID_CacheHit(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据并设置缓存
	childIDs := []int64{1, 2, 3}
	data, _ := json.Marshal(childIDs)
	cacheKey := "ref:100:children"
	mr.Set(cacheKey, string(data))

	// 设置子记录缓存
	for i := 1; i <= 3; i++ {
		entity := &TestEntity{ID: int64(i), Name: fmt.Sprintf("child%d", i), RefID: 100}
		entityData, _ := json.Marshal(entity)
		mr.Set(keyFunc(int64(i)), string(entityData))
	}

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		db:           db,
		redis:        client,
		refPrefix:    "ref",
		childKeyFunc: keyFunc,
		ttl:          10 * time.Minute,
		getRefID:     getRefID,
		getChildID:   getChildID,
		refField:     "ref_id",
		orderField:   "id",
		batchSize:    1000,
	}

	ctx := context.Background()
	children, err := refMgr.FindListByRefID(ctx, 100)
	require.NoError(t, err)
	assert.Len(t, children, 3)
}

func TestRefCacheManager_FindListByRefID_CacheMiss(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据库数据
	entities := []*TestEntity{
		{ID: 1, Name: "child1", RefID: 100},
		{ID: 2, Name: "child2", RefID: 100},
		{ID: 3, Name: "child3", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		db:           db,
		redis:        client,
		refPrefix:    "ref",
		childKeyFunc: keyFunc,
		ttl:          10 * time.Minute,
		getRefID:     getRefID,
		getChildID:   getChildID,
		refField:     "ref_id",
		orderField:   "id",
		batchSize:    1000,
	}

	ctx := context.Background()
	children, err := refMgr.FindListByRefID(ctx, 100)
	require.NoError(t, err)
	assert.Len(t, children, 3)

	// 验证缓存已设置
	assert.True(t, cacheExists(mr, "ref:100:children"))
}

func TestRefCacheManager_FindListByRefID_EmptyResult(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		db:           db,
		redis:        client,
		refPrefix:    "ref",
		childKeyFunc: keyFunc,
		ttl:          10 * time.Minute,
		getRefID:     getRefID,
		getChildID:   getChildID,
		refField:     "ref_id",
		orderField:   "id",
		batchSize:    1000,
	}

	ctx := context.Background()
	children, err := refMgr.FindListByRefID(ctx, 999)
	require.NoError(t, err)
	assert.Empty(t, children)

	// 验证空列表缓存已设置
	assert.True(t, cacheExists(mr, "ref:999:children"))
}

func TestRefCacheManager_FindListByRefIDs(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据库数据
	entities := []*TestEntity{
		{ID: 1, Name: "child1", RefID: 100},
		{ID: 2, Name: "child2", RefID: 100},
		{ID: 3, Name: "child3", RefID: 200},
		{ID: 4, Name: "child4", RefID: 200},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		db:           db,
		redis:        client,
		refPrefix:    "ref",
		childKeyFunc: keyFunc,
		ttl:          10 * time.Minute,
		getRefID:     getRefID,
		getChildID:   getChildID,
		refField:     "ref_id",
		orderField:   "id",
		batchSize:    1000,
	}

	ctx := context.Background()
	result, err := refMgr.FindListByRefIDs(ctx, []int64{100, 200})
	require.NoError(t, err)
	assert.Len(t, result, 2)
	assert.Len(t, result[100], 2)
	assert.Len(t, result[200], 2)
}

func TestRefCacheManager_FindListByRefIDs_Empty(t *testing.T) {
	refMgr := &RefCacheManager[TestEntity, int64, int64]{}

	ctx := context.Background()
	result, err := refMgr.FindListByRefIDs(ctx, []int64{})
	require.NoError(t, err)
	assert.Empty(t, result)
}

func TestRefCacheManager_fetchChildrenByRefID(t *testing.T) {
	db := setupTestDB(t)

	// 准备大量数据测试分批
	for i := 1; i <= 1500; i++ {
		entity := &TestEntity{ID: int64(i), Name: fmt.Sprintf("child%d", i), RefID: 100}
		require.NoError(t, db.Create(entity).Error)
	}

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		db:         db,
		refField:   "ref_id",
		orderField: "id",
		batchSize:  1000,
	}

	ctx := context.Background()
	children, err := refMgr.fetchChildrenByRefID(ctx, 100)
	require.NoError(t, err)
	assert.Len(t, children, 1500)
}

func TestRefCacheManager_fetchChildrenByRefID_SmallBatch(t *testing.T) {
	db := setupTestDB(t)

	// 准备数据，数量小于 batchSize
	for i := 1; i <= 100; i++ {
		entity := &TestEntity{ID: int64(i), Name: fmt.Sprintf("child%d", i), RefID: 100}
		require.NoError(t, db.Create(entity).Error)
	}

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		db:         db,
		refField:   "ref_id",
		orderField: "id",
		batchSize:  1000,
	}

	ctx := context.Background()
	children, err := refMgr.fetchChildrenByRefID(ctx, 100)
	require.NoError(t, err)
	assert.Len(t, children, 100)
}

func TestRefCacheManager_fetchChildrenByRefIDs(t *testing.T) {
	db := setupTestDB(t)

	// 准备数据
	entities := []*TestEntity{
		{ID: 1, Name: "child1", RefID: 100},
		{ID: 2, Name: "child2", RefID: 100},
		{ID: 3, Name: "child3", RefID: 200},
		{ID: 4, Name: "child4", RefID: 200},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		db:         db,
		getRefID:   getRefID,
		refField:   "ref_id",
		orderField: "id",
		batchSize:  1000,
	}

	ctx := context.Background()
	result, err := refMgr.fetchChildrenByRefIDs(ctx, []int64{100, 200})
	require.NoError(t, err)
	assert.Len(t, result, 2)
	assert.Len(t, result[100], 2)
	assert.Len(t, result[200], 2)
}

func TestRefCacheManager_fetchChildrenByRefIDs_BatchSplit(t *testing.T) {
	db := setupTestDB(t)

	// 准备数据，测试分批
	for i := 1; i <= 100; i++ {
		entity := &TestEntity{ID: int64(i), Name: fmt.Sprintf("child%d", i), RefID: int64(i)}
		require.NoError(t, db.Create(entity).Error)
	}

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		db:         db,
		getRefID:   getRefID,
		refField:   "ref_id",
		orderField: "id",
		batchSize:  10, // 小的 batchSize 测试分批
	}

	ctx := context.Background()
	refIDs := make([]int64, 50)
	for i := 0; i < 50; i++ {
		refIDs[i] = int64(i + 1)
	}

	result, err := refMgr.fetchChildrenByRefIDs(ctx, refIDs)
	require.NoError(t, err)
	assert.Len(t, result, 50)
}

func TestRefCacheManager_fetchChildrenByRefIDs_Empty(t *testing.T) {
	refMgr := &RefCacheManager[TestEntity, int64, int64]{}

	ctx := context.Background()
	result, err := refMgr.fetchChildrenByRefIDs(ctx, []int64{})
	require.NoError(t, err)
	assert.Empty(t, result)
}

func TestRefCacheManager_getChildrenByIDs(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据
	entities := []*TestEntity{
		{ID: 1, Name: "child1", RefID: 100},
		{ID: 2, Name: "child2", RefID: 100},
		{ID: 3, Name: "child3", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	// 设置部分缓存
	data1, _ := json.Marshal(entities[0])
	mr.Set(keyFunc(1), string(data1))

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		db:           db,
		redis:        client,
		childKeyFunc: keyFunc,
		ttl:          10 * time.Minute,
		getChildID:   getChildID,
		batchSize:    1000,
	}

	ctx := context.Background()
	children, err := refMgr.getChildrenByIDs(ctx, []int64{1, 2, 3})
	require.NoError(t, err)
	assert.Len(t, children, 3)
}

func TestRefCacheManager_getChildrenByIDs_Empty(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		redis:        client,
		childKeyFunc: keyFunc,
	}

	ctx := context.Background()
	children, err := refMgr.getChildrenByIDs(ctx, []int64{})
	require.NoError(t, err)
	assert.Empty(t, children)
}

func TestRefCacheManager_cacheChildrenByRefID(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		redis:        client,
		refPrefix:    "ref",
		childKeyFunc: keyFunc,
		ttl:          10 * time.Minute,
		getChildID:   getChildID,
	}

	children := []*TestEntity{
		{ID: 1, Name: "child1", RefID: 100},
		{ID: 2, Name: "child2", RefID: 100},
	}

	ctx := context.Background()
	err := refMgr.cacheChildrenByRefID(ctx, 100, children)
	require.NoError(t, err)

	// 验证缓存已设置
	assert.True(t, cacheExists(mr, "ref:100:children"))
}

func TestRefCacheManager_cacheChildrenByRefID_Empty(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		redis:        client,
		refPrefix:    "ref",
		childKeyFunc: keyFunc,
		ttl:          10 * time.Minute,
		getChildID:   getChildID,
	}

	ctx := context.Background()
	err := refMgr.cacheChildrenByRefID(ctx, 100, []*TestEntity{})
	require.NoError(t, err)

	// 验证空列表缓存已设置
	assert.True(t, cacheExists(mr, "ref:100:children"))
}

func TestRefCacheManager_buildRefCacheKey(t *testing.T) {
	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		refPrefix: "ref",
	}

	key := refMgr.buildRefCacheKey(100)
	assert.Equal(t, "ref:100:children", key)

	key2 := refMgr.buildRefCacheKey(200)
	assert.Equal(t, "ref:200:children", key2)
}

func TestRefCacheManager_InvalidateRefCache(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	// 设置缓存
	mr.Set("ref:100:children", "cached_data")

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		redis:     client,
		refPrefix: "ref",
	}

	ctx := context.Background()
	err := refMgr.InvalidateRefCache(ctx, 100)
	require.NoError(t, err)

	// 验证缓存已删除
	assert.False(t, cacheExists(mr, "ref:100:children"))
}

func TestRefCacheManager_InvalidateRefBatch(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	// 设置多个缓存
	for i := 100; i <= 102; i++ {
		mr.Set(fmt.Sprintf("ref:%d:children", i), "cached_data")
	}

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		redis:     client,
		refPrefix: "ref",
	}

	ctx := context.Background()
	err := refMgr.InvalidateRefBatch(ctx, []int64{100, 101, 102})
	require.NoError(t, err)

	// 验证所有缓存已删除
	for i := 100; i <= 102; i++ {
		assert.False(t, cacheExists(mr, fmt.Sprintf("ref:%d:children", i)))
	}
}

func TestRefCacheManager_InvalidateRefBatch_Empty(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	refMgr := &RefCacheManager[TestEntity, int64, int64]{
		redis:     client,
		refPrefix: "ref",
	}

	ctx := context.Background()
	err := refMgr.InvalidateRefBatch(ctx, []int64{})
	require.NoError(t, err)
}

// =====================================================
// RefCachedRepository 测试
// =====================================================

func TestNewRefCachedRepository(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	config := CacheConfig{
		DefaultTTL:   5 * time.Minute,
		BatchSize:    50,
		RefKeyPrefix: "test_ref",
		RefTTL:       3 * time.Minute,
		OrderField:   "id",
	}

	repo := NewRefCachedRepository(
		db,
		client,
		"ref_id",
		keyFunc,
		getID,
		getRefID,
		config,
	)

	assert.NotNil(t, repo)
	assert.NotNil(t, repo.BaseCachedRepository)
	assert.NotNil(t, repo.refMgr)
	assert.Equal(t, "test_ref", repo.refMgr.refPrefix)
	assert.Equal(t, "ref_id", repo.refMgr.refField)
	assert.Equal(t, "id", repo.refMgr.orderField)
}

func TestNewRefCachedRepository_DefaultConfig(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	config := CacheConfig{}

	repo := NewRefCachedRepository(
		db,
		client,
		"ref_id",
		keyFunc,
		getID,
		getRefID,
		config,
	)

	// 验证默认值
	assert.Equal(t, "ref", repo.refMgr.refPrefix)
	assert.Equal(t, "id", repo.refMgr.orderField)
	assert.Equal(t, 1000, repo.refMgr.batchSize)
}

func TestRefCachedRepository_FindListByRefID(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据
	entities := []*TestEntity{
		{ID: 1, Name: "child1", RefID: 100},
		{ID: 2, Name: "child2", RefID: 100},
		{ID: 3, Name: "child3", RefID: 200},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewRefCachedRepository(
		db,
		client,
		"ref_id",
		keyFunc,
		getID,
		getRefID,
		CacheConfig{},
	)

	ctx := context.Background()
	children, err := repo.FindListByRefID(ctx, 100)
	require.NoError(t, err)
	assert.Len(t, children, 2)
}

func TestRefCachedRepository_FindListByRefIDs(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据
	entities := []*TestEntity{
		{ID: 1, Name: "child1", RefID: 100},
		{ID: 2, Name: "child2", RefID: 100},
		{ID: 3, Name: "child3", RefID: 200},
		{ID: 4, Name: "child4", RefID: 200},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewRefCachedRepository(
		db,
		client,
		"ref_id",
		keyFunc,
		getID,
		getRefID,
		CacheConfig{},
	)

	ctx := context.Background()
	result, err := repo.FindListByRefIDs(ctx, []int64{100, 200})
	require.NoError(t, err)
	assert.Len(t, result, 2)
	assert.Len(t, result[100], 2)
	assert.Len(t, result[200], 2)
}

func TestRefCachedRepository_InvalidateRefCache(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	// 设置缓存
	mr.Set("ref:100:children", "cached_data")

	repo := &RefCachedRepository[TestEntity, int64, int64]{
		refMgr: &RefCacheManager[TestEntity, int64, int64]{
			redis:     client,
			refPrefix: "ref",
		},
	}

	ctx := context.Background()
	err := repo.InvalidateRefCache(ctx, 100)
	require.NoError(t, err)
	assert.False(t, cacheExists(mr, "ref:100:children"))
}

func TestRefCachedRepository_InvalidateRefBatch(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	// 设置多个缓存
	for i := 100; i <= 102; i++ {
		mr.Set(fmt.Sprintf("ref:%d:children", i), "cached_data")
	}

	repo := &RefCachedRepository[TestEntity, int64, int64]{
		refMgr: &RefCacheManager[TestEntity, int64, int64]{
			redis:     client,
			refPrefix: "ref",
		},
	}

	ctx := context.Background()
	err := repo.InvalidateRefBatch(ctx, []int64{100, 101, 102})
	require.NoError(t, err)

	for i := 100; i <= 102; i++ {
		assert.False(t, cacheExists(mr, fmt.Sprintf("ref:%d:children", i)))
	}
}

func TestRefCachedRepository_Create(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	repo := NewRefCachedRepository(
		db,
		client,
		"ref_id",
		keyFunc,
		getID,
		getRefID,
		CacheConfig{},
	)

	ctx := context.Background()
	entity := &TestEntity{Name: "new_child", RefID: 100}
	err := repo.Create(ctx, entity)
	require.NoError(t, err)
	assert.NotZero(t, entity.ID)

	// 验证实体应该存在于数据库
	var dbEntity TestEntity
	require.NoError(t, db.First(&dbEntity, entity.ID).Error)
	assert.Equal(t, "new_child", dbEntity.Name)
}

func TestRefCachedRepository_Update(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据
	entity := &TestEntity{ID: 1, Name: "original", RefID: 100}
	require.NoError(t, db.Create(entity).Error)

	// 设置实体缓存和关联缓存
	entityData, _ := json.Marshal(entity)
	mr.Set(keyFunc(1), string(entityData))
	mr.Set("ref:100:children", "[1]")

	repo := NewRefCachedRepository(
		db,
		client,
		"ref_id",
		keyFunc,
		getID,
		getRefID,
		CacheConfig{RefKeyPrefix: "ref"},
	)

	ctx := context.Background()
	updatedEntity := &TestEntity{ID: 1, Name: "updated", RefID: 100}
	err := repo.Update(ctx, 1, updatedEntity)
	require.NoError(t, err)

	// 验证实体缓存已失效
	assert.False(t, cacheExists(mr, keyFunc(1)))

	// 验证关联缓存已失效
	assert.False(t, cacheExists(mr, "ref:100:children"))

	// 验证数据库已更新
	var dbEntity TestEntity
	require.NoError(t, db.First(&dbEntity, 1).Error)
	assert.Equal(t, "updated", dbEntity.Name)
}

func TestRefCachedRepository_Delete(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据
	entity := &TestEntity{ID: 1, Name: "to_delete", RefID: 100}
	require.NoError(t, db.Create(entity).Error)

	// 设置缓存
	entityData, _ := json.Marshal(entity)
	mr.Set(keyFunc(1), string(entityData))
	mr.Set("ref:100:children", "[1]")

	repo := NewRefCachedRepository(
		db,
		client,
		"ref_id",
		keyFunc,
		getID,
		getRefID,
		CacheConfig{RefKeyPrefix: "ref"},
	)

	ctx := context.Background()
	err := repo.Delete(ctx, 1)
	require.NoError(t, err)

	// 验证实体缓存已失效
	assert.False(t, cacheExists(mr, keyFunc(1)))

	// 验证关联缓存已失效
	assert.False(t, cacheExists(mr, "ref:100:children"))

	// 验证数据库已删除
	var dbEntity TestEntity
	err = db.First(&dbEntity, 1).Error
	assert.Error(t, err)
}

func TestRefCachedRepository_Delete_NotFound(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	repo := NewRefCachedRepository(
		db,
		client,
		"ref_id",
		keyFunc,
		getID,
		getRefID,
		CacheConfig{},
	)

	ctx := context.Background()
	err := repo.Delete(ctx, 999)
	assert.Error(t, err)
	assert.Equal(t, gorm.ErrRecordNotFound, err)
}

// =====================================================
// 排序功能测试
// =====================================================

func TestRefCacheManager_OrderField(t *testing.T) {
	db := setupTestDB(t)

	// 准备数据，使用带排序字段的实体
	entities := []*TestEntityWithOrder{
		{ID: 1, Name: "item1", RefID: 100, OrderNum: 3},
		{ID: 2, Name: "item2", RefID: 100, OrderNum: 1},
		{ID: 3, Name: "item3", RefID: 100, OrderNum: 2},
	}

	// 创建表
	require.NoError(t, db.AutoMigrate(&TestEntityWithOrder{}))
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	getOrderRefID := func(e *TestEntityWithOrder) int64 { return e.RefID }
	getOrderChildID := func(e *TestEntityWithOrder) int64 { return e.ID }

	refMgr := &RefCacheManager[TestEntityWithOrder, int64, int64]{
		db:         db,
		refField:   "ref_id",
		orderField: "order_num",
		batchSize:  1000,
		getRefID:   getOrderRefID,
		getChildID: getOrderChildID,
	}

	ctx := context.Background()
	children, err := refMgr.fetchChildrenByRefID(ctx, 100)
	require.NoError(t, err)
	assert.Len(t, children, 3)

	// 验证排序顺序
	assert.Equal(t, int64(2), children[0].ID) // OrderNum=1
	assert.Equal(t, int64(3), children[1].ID) // OrderNum=2
	assert.Equal(t, int64(1), children[2].ID) // OrderNum=3
}

// =====================================================
// 错误处理测试
// =====================================================

func TestBatchLoader_loadBatch_FetchError(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)

	loader := &BatchLoader[TestEntity, int64]{
		redis:       client,
		keyFunc:     keyFunc,
		ttl:         10 * time.Minute,
		batchSize:   100,
		flightGroup: &singleflight.Group{},
	}

	fetchFunc := func(ctx context.Context, ids []int64) (map[int64]*TestEntity, error) {
		return nil, errors.New("database error")
	}

	ctx := context.Background()
	_, err := loader.loadBatch(ctx, []int64{1, 2, 3}, fetchFunc)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "database error")
}

// =====================================================
// 并发测试
// =====================================================

func TestBatchLoader_ConcurrentAccess(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据
	entity := &TestEntity{ID: 1, Name: "concurrent_test", RefID: 100}
	require.NoError(t, db.Create(entity).Error)

	loader := &BatchLoader[TestEntity, int64]{
		db:          db,
		redis:       client,
		keyFunc:     keyFunc,
		ttl:         10 * time.Minute,
		batchSize:   100,
		flightGroup: &singleflight.Group{},
	}

	ctx := context.Background()

	// 模拟并发请求
	done := make(chan bool)
	for i := 0; i < 10; i++ {
		go func() {
			result, err := loader.getByID(ctx, 1, keyFunc(1))
			assert.NoError(t, err)
			assert.Equal(t, int64(1), result.ID)
			done <- true
		}()
	}

	// 等待所有请求完成
	for i := 0; i < 10; i++ {
		<-done
	}
}

// =====================================================
// 边界条件测试
// =====================================================

func TestCacheConfig_ZeroBatchSize(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// batchSize=0 应该使用默认值
	config := CacheConfig{
		BatchSize: 0,
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		config,
	)

	assert.Equal(t, 1000, repo.config.BatchSize)
}

func TestCacheConfig_NegativeBatchSize(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// batchSize<0 应该使用默认值
	config := CacheConfig{
		BatchSize: -10,
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		config,
	)

	assert.Equal(t, 1000, repo.config.BatchSize)
}

func TestCacheConfig_ZeroTTL(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// TTL=0 应该使用默认值
	config := CacheConfig{
		DefaultTTL: 0,
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		config,
	)

	assert.Equal(t, 10*time.Minute, repo.config.DefaultTTL)
}

func TestRefCacheConfig_ZeroRefTTL(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// RefTTL=0 应该使用 DefaultTTL
	config := CacheConfig{
		DefaultTTL: 5 * time.Minute,
		RefTTL:     0,
	}

	repo := NewRefCachedRepository(
		db,
		client,
		"ref_id",
		keyFunc,
		getID,
		getRefID,
		config,
	)

	// RefTTL 应该等于 DefaultTTL
	assert.Equal(t, 5*time.Minute, repo.refMgr.ttl)
}

func TestRefCacheConfig_EmptyOrderField(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 空的 OrderField 应该使用默认 "id"
	config := CacheConfig{
		OrderField: "",
	}

	repo := NewRefCachedRepository(
		db,
		client,
		"ref_id",
		keyFunc,
		getID,
		getRefID,
		config,
	)

	assert.Equal(t, "id", repo.refMgr.orderField)
}

func TestRefCacheConfig_EmptyRefKeyPrefix(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 空的 RefKeyPrefix 应该使用默认 "ref"
	config := CacheConfig{
		RefKeyPrefix: "",
	}

	repo := NewRefCachedRepository(
		db,
		client,
		"ref_id",
		keyFunc,
		getID,
		getRefID,
		config,
	)

	assert.Equal(t, "ref", repo.refMgr.refPrefix)
}

// =====================================================
// 辅助函数测试
// =====================================================

func TestSortStringsForBatchKey(t *testing.T) {
	// 测试排序后的字符串是否一致
	ids := []int64{3, 1, 2, 5, 4}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = keyFunc(id)
	}
	sort.Strings(keys)
	expected := "batch:test:entity:1,test:entity:2,test:entity:3,test:entity:4,test:entity:5"
	actual := "batch:" + strings.Join(keys, ",")
	assert.Equal(t, expected, actual)
}

// =====================================================
// FindByCondition 测试
// =====================================================

func TestBaseCachedRepository_FindByCondition_CacheHit(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据库数据
	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
		{ID: 2, Name: "test2", RefID: 100},
		{ID: 3, Name: "test3", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	// 设置查询条件缓存（ID列表）
	cond := QueryCond{
		Where:  "ref_id = ?",
		Args:   []any{100},
		Order:  []string{"id ASC"},
		Limit:  10,
		Offset: 0,
	}
	cacheKey := repo.buildQueryKey(context.Background(), cond)
	ids := []int64{1, 2, 3}
	idsData, _ := json.Marshal(ids)
	mr.Set(cacheKey, string(idsData))

	// 设置实体缓存
	for _, e := range entities {
		data, _ := json.Marshal(e)
		mr.Set(keyFunc(e.ID), string(data))
	}

	ctx := context.Background()
	results, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	assert.Len(t, results, 3)
	assert.Equal(t, "test1", results[0].Name)
	assert.Equal(t, "test2", results[1].Name)
	assert.Equal(t, "test3", results[2].Name)
}

func TestBaseCachedRepository_FindByCondition_CacheMiss(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据库数据
	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
		{ID: 2, Name: "test2", RefID: 100},
		{ID: 3, Name: "test3", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	cond := QueryCond{
		Where:  "ref_id = ?",
		Args:   []any{100},
		Order:  []string{"id ASC"},
		Limit:  10,
		Offset: 0,
	}

	ctx := context.Background()
	results, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	assert.Len(t, results, 3)

	// 验证查询缓存已设置
	cacheKey := repo.buildQueryKey(context.Background(), cond)
	assert.True(t, cacheExists(mr, cacheKey))

	// 验证实体缓存已设置
	for _, e := range entities {
		assert.True(t, cacheExists(mr, keyFunc(e.ID)))
	}
}

func TestBaseCachedRepository_FindByCondition_EmptyResult(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	cond := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{999}, // 不存在的 ref_id
		Limit: 10,
	}

	ctx := context.Background()
	results, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	assert.Empty(t, results)

	// 验证空结果也被缓存（防穿透）
	cacheKey := repo.buildQueryKey(context.Background(), cond)
	assert.True(t, cacheExists(mr, cacheKey))

	// 再次查询应该命中缓存
	results2, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	assert.Empty(t, results2)
}

func TestBaseCachedRepository_FindByCondition_LimitMax(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备超过1000条数据
	for i := 1; i <= 1500; i++ {
		require.NoError(t, db.Create(&TestEntity{ID: int64(i), Name: fmt.Sprintf("test%d", i), RefID: 100}).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	// 设置超过最大限制的 limit
	cond := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{100},
		Limit: 1500, // 超过最大值 1000
	}

	ctx := context.Background()
	results, err := repo.FindByCondition(ctx, cond)
	// 应该返回错误，而不是静默截断
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds maximum")
	assert.Nil(t, results)
}

func TestBaseCachedRepository_FindByCondition_WithWhere(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备不同 ref_id 的数据
	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
		{ID: 2, Name: "test2", RefID: 100},
		{ID: 3, Name: "test3", RefID: 200},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	cond := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{200},
		Limit: 10,
	}

	ctx := context.Background()
	results, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	assert.Len(t, results, 1)
	assert.Equal(t, "test3", results[0].Name)
}

func TestBaseCachedRepository_FindByCondition_WithOrder(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	entities := []*TestEntity{
		{ID: 1, Name: "alpha", RefID: 100},
		{ID: 2, Name: "beta", RefID: 100},
		{ID: 3, Name: "gamma", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	// 按 name DESC 排序
	cond := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{100},
		Order: []string{"name DESC"},
		Limit: 10,
	}

	ctx := context.Background()
	results, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	assert.Len(t, results, 3)
	// 验证排序顺序
	assert.Equal(t, "gamma", results[0].Name)
	assert.Equal(t, "beta", results[1].Name)
	assert.Equal(t, "alpha", results[2].Name)
}

func TestBaseCachedRepository_FindByCondition_WithOffset(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
		{ID: 2, Name: "test2", RefID: 100},
		{ID: 3, Name: "test3", RefID: 100},
		{ID: 4, Name: "test4", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	// 跳过前2条，取2条
	cond := QueryCond{
		Where:  "ref_id = ?",
		Args:   []any{100},
		Order:  []string{"id ASC"},
		Limit:  2,
		Offset: 2,
	}

	ctx := context.Background()
	results, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	assert.Len(t, results, 2)
	assert.Equal(t, "test3", results[0].Name)
	assert.Equal(t, "test4", results[1].Name)
}

func TestBaseCachedRepository_FindByCondition_CombinedConditions(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	entities := []*TestEntity{
		{ID: 1, Name: "alpha", RefID: 100},
		{ID: 2, Name: "beta", RefID: 100},
		{ID: 3, Name: "alpha", RefID: 200},
		{ID: 4, Name: "beta", RefID: 200},
		{ID: 5, Name: "gamma", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	// 组合条件：ref_id=100 AND name LIKE 'a%'
	// ref_id=100 且 name 以 'a' 开头的只有 ID=1 (alpha)
	// 按 id DESC 排序后还是只有一条
	// 跳过1条后就没有结果了
	cond := QueryCond{
		Where:  "ref_id = ? AND name LIKE ?",
		Args:   []any{100, "a%"},
		Order:  []string{"id DESC"},
		Limit:  1,
		Offset: 1,
	}

	ctx := context.Background()
	results, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	// 只有1条符合条件，跳过1条后应该返回空
	assert.Empty(t, results)
}

func TestBaseCachedRepository_FindByCondition_LimitZero(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	// Limit=0 表示不限制
	cond := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{100},
		Limit: 0,
	}

	ctx := context.Background()
	results, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	assert.Len(t, results, 1)
}

func TestBaseCachedRepository_FindByCondition_PartialEntityCache(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据库数据
	entities := []*TestEntity{
		{ID: 1, Name: "cached1", RefID: 100},
		{ID: 2, Name: "not_cached2", RefID: 100},
		{ID: 3, Name: "not_cached3", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	// 只设置部分实体缓存
	data1, _ := json.Marshal(entities[0])
	mr.Set(keyFunc(1), string(data1))

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	cond := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{100},
		Order: []string{"id ASC"},
		Limit: 10,
	}

	ctx := context.Background()
	results, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	assert.Len(t, results, 3)

	// 验证所有实体缓存都已设置（包括之前缺失的）
	for _, e := range entities {
		assert.True(t, cacheExists(mr, keyFunc(e.ID)))
	}
}

func TestBaseCachedRepository_buildQueryKey(t *testing.T) {
	repo := &BaseCachedRepository[TestEntity, int64]{}

	tests := []struct {
		name     string
		cond     QueryCond
		wantHash string // 验证生成的是 hash
	}{
		{
			name: "simple condition",
			cond: QueryCond{
				Where:  "ref_id = ?",
				Args:   []any{100},
				Order:  []string{"id ASC"},
				Limit:  10,
				Offset: 0,
			},
		},
		{
			name: "different args",
			cond: QueryCond{
				Where:  "ref_id = ?",
				Args:   []any{200}, // 不同参数
				Order:  []string{"id ASC"},
				Limit:  10,
				Offset: 0,
			},
		},
		{
			name: "empty condition",
			cond: QueryCond{},
		},
	}

	keys := make([]string, len(tests))
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := repo.buildQueryKey(context.Background(), tt.cond)
			// 验证 key 格式
			// "query:" + 版本号 + ":" + MD5 hash
			assert.True(t, strings.HasPrefix(key, "query:0:"))
			assert.Len(t, key, len("query:0:")+32)
			keys[i] = key
		})
	}

	// 验证不同条件生成不同的 key
	assert.NotEqual(t, keys[0], keys[1], "different args should produce different keys")
}

func TestBaseCachedRepository_buildQueryKey_Namespace(t *testing.T) {
	repo := &BaseCachedRepository[TestEntity, int64]{
		config: CacheConfig{Namespace: "file:file:v1"},
	}

	key := repo.buildQueryKey(context.Background(), QueryCond{Where: "upload_id = ?", Args: []any{"u1"}})
	assert.True(t, strings.HasPrefix(key, "file:file:v1:query:0:"))
	assert.Len(t, key, len("file:file:v1:query:0:")+32)
}

// =====================================================
// FindOneByCondition 测试
// =====================================================

func TestBaseCachedRepository_FindOneByCondition_Success(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
		{ID: 2, Name: "test2", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	cond := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{100},
		Order: []string{"id ASC"},
	}

	ctx := context.Background()
	result, err := repo.FindOneByCondition(ctx, cond)
	require.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, int64(1), result.ID)
	assert.Equal(t, "test1", result.Name)
}

func TestBaseCachedRepository_FindOneByCondition_NotFound(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	cond := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{999}, // 不存在的条件
	}

	ctx := context.Background()
	result, err := repo.FindOneByCondition(ctx, cond)
	assert.Error(t, err)
	assert.Equal(t, gorm.ErrRecordNotFound, err)
	assert.Nil(t, result)
}

func TestBaseCachedRepository_FindOneByCondition_LimitAutoSet(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
		{ID: 2, Name: "test2", RefID: 100},
		{ID: 3, Name: "test3", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	// 即使设置 Limit > 1，也应该只返回第一条
	cond := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{100},
		Limit: 10, // 这个会被自动设置为 1
	}

	ctx := context.Background()
	result, err := repo.FindOneByCondition(ctx, cond)
	require.NoError(t, err)
	assert.NotNil(t, result)
	// 应该只返回第一条（按默认顺序）
	assert.Equal(t, int64(1), result.ID)
}

func TestBaseCachedRepository_FindOneByCondition_WithOrder(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	entities := []*TestEntity{
		{ID: 1, Name: "alpha", RefID: 100},
		{ID: 2, Name: "beta", RefID: 100},
		{ID: 3, Name: "gamma", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	// 按 name DESC 排序，应该返回 "gamma"
	cond := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{100},
		Order: []string{"name DESC"},
	}

	ctx := context.Background()
	result, err := repo.FindOneByCondition(ctx, cond)
	require.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, "gamma", result.Name)
}

func TestBaseCachedRepository_FindOneByCondition_WithOffset(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
		{ID: 2, Name: "test2", RefID: 100},
		{ID: 3, Name: "test3", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	// 跳过第一条，返回第二条
	cond := QueryCond{
		Where:  "ref_id = ?",
		Args:   []any{100},
		Order:  []string{"id ASC"},
		Offset: 1,
	}

	ctx := context.Background()
	result, err := repo.FindOneByCondition(ctx, cond)
	require.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, int64(2), result.ID)
	assert.Equal(t, "test2", result.Name)
}

func TestBaseCachedRepository_FindOneByCondition_CacheHit(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	// 准备数据
	entities := []*TestEntity{
		{ID: 1, Name: "test1", RefID: 100},
	}
	for _, e := range entities {
		require.NoError(t, db.Create(e).Error)
	}

	repo := NewBaseCachedRepository(
		db,
		client,
		keyFunc,
		getID,
		CacheConfig{DefaultTTL: 5 * time.Minute},
	)

	// 预设查询缓存（ID列表）
	cond := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{100},
	}
	// 注意：FindOneByCondition 会自动设置 Limit=1
	condWithLimit := QueryCond{
		Where: "ref_id = ?",
		Args:  []any{100},
		Limit: 1,
	}
	cacheKey := repo.buildQueryKey(context.Background(), condWithLimit)
	ids := []int64{1}
	idsData, _ := json.Marshal(ids)
	mr.Set(cacheKey, string(idsData))

	// 设置实体缓存
	entityData, _ := json.Marshal(entities[0])
	mr.Set(keyFunc(1), string(entityData))

	ctx := context.Background()
	result, err := repo.FindOneByCondition(ctx, cond)
	require.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, "test1", result.Name)
}

func TestFindByCondition_RejectsUnsafeOrder(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	require.NoError(t, db.Create(&TestEntity{ID: 1, Name: "safe", RefID: 100}).Error)

	repo := NewBaseCachedRepository(db, client, keyFunc, getID, CacheConfig{})
	ctx := context.Background()

	for _, order := range [][]string{
		{"id; DROP TABLE test_entities--"},
		{"id", "name DESC, (SELECT 1)"},
		{"id", "name SIDEWAYS"},
	} {
		_, err := repo.FindByCondition(ctx, QueryCond{Order: order})
		require.Error(t, err, "order %v should be rejected", order)
	}

	// 表必须完好，数据仍在。
	var count int64
	require.NoError(t, db.Model(&TestEntity{}).Count(&count).Error)
	assert.Equal(t, int64(1), count)

	// 合法多字段排序不受影响。
	results, err := repo.FindByCondition(ctx, QueryCond{Order: []string{"name DESC", "id ASC"}})
	require.NoError(t, err)
	assert.Len(t, results, 1)
}

func TestBaseCachedRepository_UpdateOverwritesZeroValues(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	require.NoError(t, db.Create(&TestEntity{ID: 1, Name: "original", RefID: 100}).Error)
	data, _ := json.Marshal(&TestEntity{ID: 1, Name: "original", RefID: 100})
	mr.Set(keyFunc(1), string(data))

	repo := NewBaseCachedRepository(db, client, keyFunc, getID, CacheConfig{})
	ctx := context.Background()

	// 故意不设置实体主键，验证 id 参数决定更新目标；Name 与 RefID 的零值必须落库。
	require.NoError(t, repo.Update(ctx, 1, &TestEntity{Name: "", RefID: 0}))

	var stored TestEntity
	require.NoError(t, db.First(&stored, 1).Error)
	assert.Equal(t, int64(1), stored.ID)
	assert.Empty(t, stored.Name)
	assert.Zero(t, stored.RefID)
	assert.False(t, cacheExists(mr, keyFunc(1)))

	// UpdateFields 局部更新，且同样失效实体缓存。
	require.NoError(t, repo.UpdateFields(ctx, 1, map[string]any{"name": "partial"}))
	require.NoError(t, db.First(&stored, 1).Error)
	assert.Equal(t, "partial", stored.Name)
	assert.Zero(t, stored.RefID)

	require.Error(t, repo.UpdateFields(ctx, 1, nil))
}

func TestCreateInvalidatesEntityCache(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)
	ctx := context.Background()

	repo := NewBaseCachedRepository(db, client, keyFunc, getID, CacheConfig{})

	// 先查一次不存在的记录，缓存会写入哨兵值。
	_, err := repo.FindByID(ctx, 1)
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)
	require.True(t, cacheExists(mr, keyFunc(1)))

	require.NoError(t, repo.Create(ctx, &TestEntity{ID: 1, Name: "created", RefID: 100}))

	got, err := repo.FindByID(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, "created", got.Name)

	// 关联仓库同样必须清掉哨兵。
	refRepo := NewRefCachedRepository(db, client, "ref_id", keyFunc, getID, getRefID, CacheConfig{})
	_, err = refRepo.FindByID(ctx, 2)
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)

	require.NoError(t, refRepo.Create(ctx, &TestEntity{ID: 2, Name: "ref-created", RefID: 100}))

	got, err = refRepo.FindByID(ctx, 2)
	require.NoError(t, err)
	assert.Equal(t, "ref-created", got.Name)
}

func TestEntityCacheKeyIncludesNamespace(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	require.NoError(t, db.Create(&TestEntity{ID: 1, Name: "from-db", RefID: 100}).Error)
	stale, _ := json.Marshal(&TestEntity{ID: 1, Name: "stale-a", RefID: 100})
	mr.Set("ns-a:"+keyFunc(1), string(stale))

	repoA := NewBaseCachedRepository(db, client, keyFunc, getID, CacheConfig{Namespace: "ns-a"})
	repoB := NewBaseCachedRepository(db, client, keyFunc, getID, CacheConfig{Namespace: "ns-b"})
	ctx := context.Background()

	fromA, err := repoA.FindByID(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, "stale-a", fromA.Name)

	fromB, err := repoB.FindByID(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, "from-db", fromB.Name)

	assert.True(t, cacheExists(mr, "ns-a:"+keyFunc(1)))
	assert.True(t, cacheExists(mr, "ns-b:"+keyFunc(1)))
}

func TestFindByCondition_InvalidatedByWrites(t *testing.T) {
	mr := setupTestRedis(t)
	client := setupTestRedisClient(t, mr)
	db := setupTestDB(t)

	repo := NewBaseCachedRepository(db, client, keyFunc, getID, CacheConfig{Namespace: "t13"})
	ctx := context.Background()
	cond := QueryCond{Where: "ref_id = ?", Args: []any{100}}

	first, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	assert.Empty(t, first)

	require.NoError(t, repo.Create(ctx, &TestEntity{Name: "new", RefID: 100}))

	second, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	require.Len(t, second, 1)
	assert.Equal(t, "new", second[0].Name)

	require.NoError(t, repo.Update(ctx, second[0].ID, &TestEntity{Name: "changed", RefID: 200}))
	third, err := repo.FindByCondition(ctx, cond)
	require.NoError(t, err)
	assert.Empty(t, third)

	require.NoError(t, repo.Delete(ctx, second[0].ID))
	fourth, err := repo.FindByCondition(ctx, QueryCond{Where: "ref_id = ?", Args: []any{200}})
	require.NoError(t, err)
	assert.Empty(t, fourth)
}
