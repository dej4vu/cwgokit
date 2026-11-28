package logx

import (
	"fmt"
	"strings"
	"testing"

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
