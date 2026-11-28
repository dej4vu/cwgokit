// Package internal 提供 kq 使用的并发原语,均以标准库重写自 go-zero,
// 不引入 github.com/zeromicro/go-zero 依赖。
//
// 对照基线: zeromicro/go-zero @ c669688 (2026-11-18)。每个文件头标注了上游路径;
// 与上游的差异写在各自的文件注释里。
package internal
