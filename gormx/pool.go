// Copyright 2024 CloudWeGo Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gormx

import (
	"time"

	"gorm.io/gorm"
)

// PoolConfig MySQL 连接池配置
type PoolConfig struct {
	MaxIdleConns    int           // 空闲连接池最大连接数
	MaxOpenConns    int           // 最大打开连接数
	ConnMaxLifetime time.Duration // 连接最大可复用时间
	ConnMaxIdleTime time.Duration // 空闲连接最大存活时间
}

// DefaultPoolConfig 返回默认连接池配置
// 基于 GORM 官方推荐和微服务场景优化
func DefaultPoolConfig() PoolConfig {
	return PoolConfig{
		MaxIdleConns:    20,               // 保持少量空闲连接，适应微服务负载
		MaxOpenConns:    100,              // 单服务最大连接数
		ConnMaxLifetime: 10 * time.Minute, // 防止连接老化；MySQL 默认 wait_timeout 为 28800s（8 小时），10 分钟是业务经验值
		ConnMaxIdleTime: time.Minute * 5,  // 空闲连接 5 分钟后关闭（避免长时间任务导致连接失效）
	}
}

// ConfigurePool 配置 GORM 数据库连接池
// 用法示例:
//
//	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
//	if err != nil {
//	    panic(err)
//	}
//	gormx.ConfigurePool(db, gormx.DefaultPoolConfig())
func ConfigurePool(db *gorm.DB, cfg PoolConfig) error {
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}

	sqlDB.SetMaxIdleConns(cfg.MaxIdleConns)
	sqlDB.SetMaxOpenConns(cfg.MaxOpenConns)
	sqlDB.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	sqlDB.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)

	return nil
}

// ConfigurePoolWithDefaults 使用默认配置初始化连接池
// 简化调用，适用于大多数场景
// 用法示例:
//
//	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
//	if err != nil {
//	    panic(err)
//	}
//	gormx.ConfigurePoolWithDefaults(db)
func ConfigurePoolWithDefaults(db *gorm.DB) error {
	return ConfigurePool(db, DefaultPoolConfig())
}

// ShortLivedPoolConfig 返回短连接配置
// 适用于跨区域/边缘节点等网络不稳定场景
func ShortLivedPoolConfig() PoolConfig {
	return PoolConfig{
		MaxIdleConns:    1,                // 保持默认
		MaxOpenConns:    100,              // 保持默认
		ConnMaxLifetime: 1 * time.Minute,  // 连接最多存活 1 分钟
		ConnMaxIdleTime: 30 * time.Second, // 空闲 30 秒后关闭
	}
}

// ConfigurePoolWithShortLivedConns 使用短连接配置初始化连接池
// 适用于跨区域/边缘节点等网络不稳定场景
func ConfigurePoolWithShortLivedConns(db *gorm.DB) error {
	return ConfigurePool(db, ShortLivedPoolConfig())
}
