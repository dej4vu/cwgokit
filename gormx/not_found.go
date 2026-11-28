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
	"errors"

	"github.com/dej4vu/cwgokit/bizerr"
	"gorm.io/gorm"
)

// IsNotFound 检查错误是否为记录不存在
// 返回 true 表示记录不存在，false 表示其他错误或无错误
func IsNotFound(err error) bool {
	return err != nil && errors.Is(err, gorm.ErrRecordNotFound)
}

// WrapNotFound 将 GORM 的 ErrRecordNotFound 转换为业务错误码
// 记录不存在时返回 (零值, bizerr.RecordNotFound)，其他错误正常返回
// 用法示例:
//
//	m, err := dao.g.Where("id = ?", id).First(ctx)
//	return gormx.WrapNotFound(m, err)
func WrapNotFound[T any](value T, err error) (T, error) {
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			var zero T
			return zero, bizerr.RecordNotFound
		}
		return value, err
	}
	return value, nil
}

// IgnoreNotFound 将 GORM 的 ErrRecordNotFound 转换为 nil
// 记录不存在时返回 (零值, nil)，其他错误正常返回
// 适用场景：当记录不存在属于正常业务逻辑，不需要返回错误
// 用法示例:
//
//	m, err := dao.g.Where("id = ?", id).First(ctx)
//	return gormx.IgnoreNotFound(m, err)
func IgnoreNotFound[T any](value T, err error) (T, error) {
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			var zero T
			return zero, nil
		}
		return value, err
	}
	return value, nil
}
