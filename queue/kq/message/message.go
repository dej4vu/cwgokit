package message

import "github.com/segmentio/kafka-go"

// Message 封装 kafka.Message，提供便捷的 Header 操作
type Message struct {
	*kafka.Message
}

// NewMessage 创建 Message
func NewMessage(msg *kafka.Message) Message {
	return Message{Message: msg}
}

// GetHeader 获取指定 key 的 Header 值
func (m Message) GetHeader(key string) string {
	for _, h := range m.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// SetHeader 设置 Header，会覆盖已存在的同名 Header
func (m Message) SetHeader(key, val string) {
	// 移除已存在的同名 Header
	for i := 0; i < len(m.Headers); i++ {
		if m.Headers[i].Key == key {
			m.Headers = append(m.Headers[:i], m.Headers[i+1:]...)
			i--
		}
	}
	m.Headers = append(m.Headers, kafka.Header{
		Key:   key,
		Value: []byte(val),
	})
}

// Key 返回消息 Key
func (m Message) Key() []byte {
	if m.Message == nil {
		return nil
	}
	return m.Message.Key
}

// Value 返回消息 Value
func (m Message) Value() []byte {
	if m.Message == nil {
		return nil
	}
	return m.Message.Value
}
