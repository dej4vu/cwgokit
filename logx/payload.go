package logx

import (
	"fmt"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	maxRPCLogPayloadSize = 4 * 1024
	maxRPCLogEncodedSize = 64 * 1024
)

// sensitiveFieldNames 是禁止以明文写入日志的字段名（归一化：小写、去下划线/连字符）。
var sensitiveFieldNames = map[string]struct{}{
	"password":      {},
	"accesstoken":   {},
	"refreshtoken":  {},
	"token":         {},
	"authorization": {},
	"code":          {},
	"smscode":       {},
	"verifycode":    {},
	"secret":        {},
	"privatekey":    {},
	"identity":      {},
	"idcard":        {},
	"payform":       {},
	"sign":          {},
	"signature":     {},
}

// maskedMobileFieldNames 是需要部分脱敏（保留前 3 后 4）的字段名（归一化同上）。
var maskedMobileFieldNames = map[string]struct{}{
	"mobile":      {},
	"phone":       {},
	"phonenumber": {},
}

func normalizeFieldName(name protoreflect.Name) string {
	return normalizeLogFieldName(string(name))
}

func normalizeLogFieldName(name string) string {
	name = strings.ToLower(name)
	name = strings.ReplaceAll(name, "_", "")
	return strings.ReplaceAll(name, "-", "")
}

// FormatRPCPayload formats a business RPC payload as compact proto JSON.
// It falls back to Go formatting for non-proto values and caps large payloads.
func FormatRPCPayload(value any) string {
	if value == nil {
		return "<nil>"
	}

	message, ok := value.(proto.Message)
	if !ok {
		return truncateRPCPayload(fmt.Sprintf("%+v", value))
	}
	if size := proto.Size(message); size > maxRPCLogEncodedSize {
		return fmt.Sprintf("<payload too large: %d bytes>", size)
	}

	payload, err := protojson.MarshalOptions{
		UseProtoNames:   true,
		EmitUnpopulated: true,
	}.Marshal(redactSensitiveFields(message))
	if err != nil {
		return truncateRPCPayload(fmt.Sprintf("%+v (protojson error: %v)", value, err))
	}
	return truncateRPCPayload(string(payload))
}

// redactSensitiveFields 返回脱敏后的副本，避免修改调用方的原始消息。
func redactSensitiveFields(message proto.Message) proto.Message {
	cloned := proto.Clone(message)
	redactProtoFields(cloned.ProtoReflect())
	return cloned
}

func redactProtoFields(message protoreflect.Message) {
	var toMask []protoreflect.FieldDescriptor
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.IsMap():
			if field.MapValue().Kind() == protoreflect.MessageKind {
				value.Map().Range(func(_ protoreflect.MapKey, item protoreflect.Value) bool {
					redactProtoFields(item.Message())
					return true
				})
			}
		case field.IsList():
			if field.Kind() == protoreflect.MessageKind {
				list := value.List()
				for i := 0; i < list.Len(); i++ {
					redactProtoFields(list.Get(i).Message())
				}
			}
		case field.Kind() == protoreflect.MessageKind:
			redactProtoFields(value.Message())
		case field.Kind() == protoreflect.StringKind:
			name := normalizeFieldName(field.Name())
			if _, ok := sensitiveFieldNames[name]; ok {
				toMask = append(toMask, field)
			} else if _, ok := maskedMobileFieldNames[name]; ok {
				toMask = append(toMask, field)
			}
		}
		return true
	})
	for _, field := range toMask {
		masked := "***"
		if _, ok := maskedMobileFieldNames[normalizeFieldName(field.Name())]; ok {
			masked = maskMobile(message.Get(field).String())
		}
		message.Set(field, protoreflect.ValueOfString(masked))
	}
}

func maskMobile(mobile string) string {
	if len(mobile) < 8 {
		return "***"
	}
	return mobile[:3] + "****" + mobile[len(mobile)-4:]
}

func truncateRPCPayload(payload string) string {
	if len(payload) <= maxRPCLogPayloadSize {
		return payload
	}
	return payload[:maxRPCLogPayloadSize] +
		fmt.Sprintf("...(truncated, total %d bytes)", len(payload))
}
