// Package pbjson 负责 protobuf 消息与网关 HTTP 响应的 JSON 编解码。
//
// 业务数据按 protobuf JSON 规范编码（64 位整数输出字符串），
// 信封部分直接拼接进同一块缓冲，避免二次序列化与额外拷贝。
package pbjson

import (
	"encoding/json"
	"reflect"
	"strconv"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	// ContentType 是网关 JSON 响应的 Content-Type。
	ContentType = "application/json; charset=utf-8"

	successMsg   = "OK"
	maxPooledCap = 64 << 10
)

var (
	restOpts      = protojson.MarshalOptions{EmitUnpopulated: true}
	eventOpts     = protojson.MarshalOptions{}
	unmarshalOpts = protojson.UnmarshalOptions{DiscardUnknown: true}
	encoderPool   = sync.Pool{New: func() any { return &Encoder{buf: make([]byte, 0, 1024)} }}
)

// Envelope 是网关响应信封的 wire 契约。
//
// Data 由各接口自己的 proto 消息决定；protobuf 没有泛型，无法把这个字段写进
// 某个 proto 消息定义，因此信封的固定部分在这里声明。
type Envelope struct {
	Code      int32           `json:"code"`
	Msg       string          `json:"msg"`
	Data      json.RawMessage `json:"data"`
	Timestamp string          `json:"timestamp"`
}

// Encoder 复用一块输出缓冲，避免每个响应重新分配。
//
// Success/Error 返回的切片只在 Put 之前有效，调用方要先完成响应写入。
type Encoder struct {
	buf []byte
}

// Get 取一个空闲的 Encoder，用完必须 Put。
func Get() *Encoder {
	return encoderPool.Get().(*Encoder)
}

// Put 归还 Encoder；异常大的缓冲不回收，避免池被个别响应撑大。
func Put(e *Encoder) {
	if e == nil {
		return
	}
	if cap(e.buf) > maxPooledCap {
		return
	}
	e.buf = e.buf[:0]
	encoderPool.Put(e)
}

// Success 编码成功响应：
//
//	{"code":0,"msg":"OK","data":<proto>,"timestamp":"<unix>"}
//
// data 为 proto.Message 时走 protojson（int64 输出字符串、零值字段保留），
// 为 nil 或类型化 nil 时输出 null，其它类型回退标准库。
func (e *Encoder) Success(data any) ([]byte, error) {
	e.buf = appendHead(e.buf[:0], 0, successMsg)
	buf, err := appendData(e.buf, data)
	if err != nil {
		return nil, err
	}
	e.buf = appendTail(buf, time.Now().Unix())
	return e.buf, nil
}

// Error 编码错误响应，data 固定为 null。
func (e *Encoder) Error(code int32, msg string) []byte {
	e.buf = appendHead(e.buf[:0], code, msg)
	e.buf = append(e.buf, "null"...)
	e.buf = appendTail(e.buf, time.Now().Unix())
	return e.buf
}

// MarshalEvent 编码 SSE 事件负载：保持 proto 默认行为（不补零值字段），
// 避免每个事件都带上一堆空字段。
func MarshalEvent(m proto.Message) ([]byte, error) {
	if isNilMessage(m) {
		return []byte("null"), nil
	}
	return eventOpts.Marshal(m)
}

// UnmarshalProto 按 protobuf JSON 规范解析请求体：
// 64 位整数同时接受字符串与数字，未知字段忽略（与旧解码器一样宽松）。
func UnmarshalProto(data []byte, m proto.Message) error {
	return unmarshalOpts.Unmarshal(data, m)
}

func appendHead(dst []byte, code int32, msg string) []byte {
	dst = append(dst, `{"code":`...)
	dst = strconv.AppendInt(dst, int64(code), 10)
	dst = append(dst, `,"msg":`...)
	// 不能用 strconv.AppendQuote：它对控制字符输出 \xNN，不是合法 JSON。
	raw, _ := json.Marshal(msg)
	dst = append(dst, raw...)
	return append(dst, `,"data":`...)
}

func appendTail(dst []byte, ts int64) []byte {
	dst = append(dst, `,"timestamp":"`...)
	dst = strconv.AppendInt(dst, ts, 10)
	return append(dst, `"}`...)
}

func appendData(dst []byte, data any) ([]byte, error) {
	if data == nil {
		return append(dst, "null"...), nil
	}
	if m, ok := data.(proto.Message); ok {
		if isNilMessage(m) {
			return append(dst, "null"...), nil
		}
		return restOpts.MarshalAppend(dst, m)
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	return append(dst, raw...), nil
}

func isNilMessage(m proto.Message) bool {
	if m == nil {
		return true
	}
	v := reflect.ValueOf(m)
	return v.Kind() == reflect.Pointer && v.IsNil()
}
