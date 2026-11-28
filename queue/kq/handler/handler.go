package handler

import (
	"context"

	"github.com/dej4vu/cwgokit/queue/kq/message"
)

// Handler 消息处理器接口
type Handler interface {
	Handle(ctx context.Context, msg message.Message) error
}

// HandlerFunc 消息处理函数类型
type HandlerFunc func(ctx context.Context, msg message.Message) error

// Handle 实现 Handler 接口
func (f HandlerFunc) Handle(ctx context.Context, msg message.Message) error {
	return f(ctx, msg)
}

// ErrorHandler 错误处理器
type ErrorHandler func(ctx context.Context, msg message.Message, err error)
