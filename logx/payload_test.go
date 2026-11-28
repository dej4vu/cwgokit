package logx

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestFormatRPCPayload(t *testing.T) {
	oversized := wrapperspb.Bytes(make([]byte, maxRPCLogEncodedSize+1))
	tests := []struct {
		name  string
		value any
		want  string
	}{
		{name: "nil", value: nil, want: "<nil>"},
		{name: "protobuf message", value: wrapperspb.String("alice"), want: `"alice"`},
		{name: "non-protobuf value", value: map[string]any{"value": "alice"}, want: "map[value:alice]"},
		{
			name:  "oversized protobuf message",
			value: oversized,
			want:  fmt.Sprintf("<payload too large: %d bytes>", proto.Size(oversized)),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := FormatRPCPayload(tt.value); got != tt.want {
				t.Fatalf("FormatRPCPayload() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFormatRPCPayloadRedactsSensitiveFields(t *testing.T) {
	message, descriptor := newSensitiveTestMessage(t)

	got := FormatRPCPayload(message)
	for _, leaked := range []string{"AdminPass123", "13800138000", "token-value", "654321", "13900139000"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("FormatRPCPayload() leaked %q: %s", leaked, got)
		}
	}
	for _, masked := range []string{`"password":"***"`, `"accessToken":"***"`, `"verify_code":"***"`, `"mobile":"138****8000"`, `"phone":"139****9000"`} {
		if !strings.Contains(got, masked) {
			t.Fatalf("FormatRPCPayload() = %q, want it to contain %q", got, masked)
		}
	}
	for _, plain := range []string{`"url":"https://example.com/chat.png"`, `"nickname":"测试用户"`} {
		if !strings.Contains(got, plain) {
			t.Fatalf("FormatRPCPayload() = %q, want it to keep %q", got, plain)
		}
	}

	if got := message.Get(descriptor.Fields().ByName("password")).String(); got != "AdminPass123" {
		t.Fatalf("FormatRPCPayload() mutated the original message: password = %q", got)
	}
}

func newSensitiveTestMessage(t *testing.T) (*dynamicpb.Message, protoreflect.MessageDescriptor) {
	t.Helper()

	optional := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	stringType := descriptorpb.FieldDescriptorProto_TYPE_STRING
	messageType := descriptorpb.FieldDescriptorProto_TYPE_MESSAGE
	field := func(name string, number int32, kind descriptorpb.FieldDescriptorProto_Type, typeName string) *descriptorpb.FieldDescriptorProto {
		descriptor := &descriptorpb.FieldDescriptorProto{
			Name:   proto.String(name),
			Number: proto.Int32(number),
			Label:  &optional,
			Type:   &kind,
		}
		if typeName != "" {
			descriptor.TypeName = proto.String(typeName)
		}
		return descriptor
	}

	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:    proto.String("logx_test.proto"),
		Package: proto.String("logx_test"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("ClientInfo"),
				Field: []*descriptorpb.FieldDescriptorProto{
					field("ip", 1, stringType, ""),
					field("phone", 2, stringType, ""),
				},
			},
			{
				Name: proto.String("LoginReq"),
				Field: []*descriptorpb.FieldDescriptorProto{
					field("mobile", 1, stringType, ""),
					field("password", 2, stringType, ""),
					field("accessToken", 3, stringType, ""),
					field("verify_code", 4, stringType, ""),
					field("client", 5, messageType, ".logx_test.ClientInfo"),
					field("url", 6, stringType, ""),
					field("nickname", 7, stringType, ""),
				},
			},
		},
	}, nil)
	if err != nil {
		t.Fatalf("failed to build test descriptor: %v", err)
	}

	login := file.Messages().ByName("LoginReq")
	clientDescriptor := file.Messages().ByName("ClientInfo")
	client := dynamicpb.NewMessage(clientDescriptor)
	client.Set(clientDescriptor.Fields().ByName("ip"), protoreflect.ValueOfString("127.0.0.1"))
	client.Set(clientDescriptor.Fields().ByName("phone"), protoreflect.ValueOfString("13900139000"))

	message := dynamicpb.NewMessage(login)
	message.Set(login.Fields().ByName("mobile"), protoreflect.ValueOfString("13800138000"))
	message.Set(login.Fields().ByName("password"), protoreflect.ValueOfString("AdminPass123"))
	message.Set(login.Fields().ByName("accessToken"), protoreflect.ValueOfString("token-value"))
	message.Set(login.Fields().ByName("verify_code"), protoreflect.ValueOfString("654321"))
	message.Set(login.Fields().ByName("client"), protoreflect.ValueOfMessage(client))
	message.Set(login.Fields().ByName("url"), protoreflect.ValueOfString("https://example.com/chat.png"))
	message.Set(login.Fields().ByName("nickname"), protoreflect.ValueOfString("测试用户"))
	return message, login
}

func TestTruncateRPCPayload(t *testing.T) {
	payload := strings.Repeat("a", maxRPCLogPayloadSize+1)
	wantSuffix := "...(truncated, total 4097 bytes)"

	got := truncateRPCPayload(payload)
	if !strings.HasPrefix(got, strings.Repeat("a", maxRPCLogPayloadSize)) {
		t.Fatalf("truncateRPCPayload() did not keep the payload prefix: %q", got)
	}
	if !strings.HasSuffix(got, wantSuffix) {
		t.Fatalf("truncateRPCPayload() = %q, want suffix %q", got, wantSuffix)
	}
}

func TestFormatRPCPayloadRedactsRepeatedAndMapFields(t *testing.T) {
	message, descriptor := newCollectionTestMessage(t)

	got := FormatRPCPayload(message)
	for _, leaked := range []string{"secret-token-1", "secret-token-2", "map-secret", "13900139000"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("FormatRPCPayload() leaked %q: %s", leaked, got)
		}
	}
	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(got), &decoded))
	assert.Equal(t, []any{"***", "***"}, decoded["tokens"])
	assert.Equal(t, map[string]any{"k1": "***", "k2": "***"}, decoded["secret"])
	assert.Equal(t, []any{"139****9000"}, decoded["mobiles"])
	assert.Equal(t, "normal", decoded["nickname"])

	tokens := message.Get(descriptor.Fields().ByName("tokens")).List()
	if tokens.Len() != 2 || tokens.Get(0).String() != "secret-token-1" {
		t.Fatalf("FormatRPCPayload() mutated the original list: %v", tokens)
	}
	secret := message.Get(descriptor.Fields().ByName("secret")).Map()
	if secret.Get(protoreflect.ValueOfString("k1").MapKey()).String() != "map-secret" {
		t.Fatalf("FormatRPCPayload() mutated the original map: %v", secret)
	}
}

func newCollectionTestMessage(t *testing.T) (*dynamicpb.Message, protoreflect.MessageDescriptor) {
	t.Helper()

	optional := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	repeated := descriptorpb.FieldDescriptorProto_LABEL_REPEATED
	stringType := descriptorpb.FieldDescriptorProto_TYPE_STRING
	messageType := descriptorpb.FieldDescriptorProto_TYPE_MESSAGE
	field := func(name string, number int32, label descriptorpb.FieldDescriptorProto_Label, kind descriptorpb.FieldDescriptorProto_Type, typeName string) *descriptorpb.FieldDescriptorProto {
		descriptor := &descriptorpb.FieldDescriptorProto{
			Name:   proto.String(name),
			Number: proto.Int32(number),
			Label:  &label,
			Type:   &kind,
		}
		if typeName != "" {
			descriptor.TypeName = proto.String(typeName)
		}
		return descriptor
	}
	mapEntry := func(name string) *descriptorpb.DescriptorProto {
		return &descriptorpb.DescriptorProto{
			Name: proto.String(name),
			Field: []*descriptorpb.FieldDescriptorProto{
				field("key", 1, optional, stringType, ""),
				field("value", 2, optional, stringType, ""),
			},
			Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
		}
	}

	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:    proto.String("logx_collection_test.proto"),
		Package: proto.String("logx_test"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("Collections"),
				Field: []*descriptorpb.FieldDescriptorProto{
					field("tokens", 1, repeated, stringType, ""),
					field("secret", 2, repeated, messageType, ".logx_test.Collections.SecretEntry"),
					field("mobiles", 3, repeated, stringType, ""),
					field("nickname", 4, optional, stringType, ""),
				},
				NestedType: []*descriptorpb.DescriptorProto{
					mapEntry("SecretEntry"),
				},
			},
		},
	}, nil)
	if err != nil {
		t.Fatalf("failed to build test descriptor: %v", err)
	}

	descriptor := file.Messages().ByName("Collections")
	message := dynamicpb.NewMessage(descriptor)
	tokens := message.Mutable(descriptor.Fields().ByName("tokens")).List()
	tokens.Append(protoreflect.ValueOfString("secret-token-1"))
	tokens.Append(protoreflect.ValueOfString("secret-token-2"))
	secret := message.Mutable(descriptor.Fields().ByName("secret")).Map()
	secret.Set(protoreflect.ValueOfString("k1").MapKey(), protoreflect.ValueOfString("map-secret"))
	secret.Set(protoreflect.ValueOfString("k2").MapKey(), protoreflect.ValueOfString("map-secret-2"))
	mobiles := message.Mutable(descriptor.Fields().ByName("mobiles")).List()
	mobiles.Append(protoreflect.ValueOfString("13900139000"))
	message.Set(descriptor.Fields().ByName("nickname"), protoreflect.ValueOfString("normal"))
	return message, descriptor
}

func TestTruncateUTF8Safe(t *testing.T) {
	payload := strings.Repeat("中", 2000)

	rpc := truncateRPCPayload(payload)
	if !utf8.ValidString(rpc) {
		t.Fatalf("truncateRPCPayload() produced invalid UTF-8: %q", rpc[len(rpc)-10:])
	}
	if !strings.HasSuffix(rpc, fmt.Sprintf("...(truncated, total %d bytes)", len(payload))) {
		t.Fatalf("truncateRPCPayload() suffix = %q", rpc)
	}

	jsonLog := truncateJSONLog(payload, 1000)
	if !utf8.ValidString(jsonLog) {
		t.Fatalf("truncateJSONLog() produced invalid UTF-8: %q", jsonLog[len(jsonLog)-10:])
	}
	if !strings.HasPrefix(payload, strings.TrimSuffix(jsonLog, fmt.Sprintf("...(truncated, total %d bytes)", len(payload)))) {
		t.Fatalf("truncateJSONLog() did not keep the original prefix")
	}

	if got := truncateUTF8("abc", 10); got != "abc" {
		t.Fatalf("truncateUTF8() = %q, want abc", got)
	}
	if got := truncateUTF8("abc", 0); got != "" {
		t.Fatalf("truncateUTF8() = %q, want empty", got)
	}
}
