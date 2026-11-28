package pbjson

import (
	"encoding/json"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestSuccessEncodesProtoAndTimestamp(t *testing.T) {
	enc := Get()
	defer Put(enc)

	body, err := enc.Success(&wrapperspb.Int64Value{Value: 9007199254740993})
	if err != nil {
		t.Fatalf("Success() error = %v", err)
	}

	want := `{"code":0,"msg":"OK","data":"9007199254740993","timestamp":"`
	if !strings.HasPrefix(string(body), want) || !strings.HasSuffix(string(body), `"}`) {
		t.Fatalf("body = %s", body)
	}

	var env Envelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	if env.Code != 0 || env.Msg != "OK" {
		t.Fatalf("envelope = %+v", env)
	}
	if env.Timestamp == "" || strings.Trim(env.Timestamp, "0123456789") != "" {
		t.Fatalf("timestamp = %q, want numeric string", env.Timestamp)
	}
}

func TestSuccessWritesNullForNilData(t *testing.T) {
	enc := Get()
	defer Put(enc)

	var typedNil *emptypb.Empty
	for _, data := range []any{nil, typedNil} {
		body, err := enc.Success(data)
		if err != nil {
			t.Fatalf("Success(%T) error = %v", data, err)
		}
		if !strings.Contains(string(body), `"data":null`) {
			t.Fatalf("Success(%T) body = %s", data, body)
		}
	}
}

func TestErrorWritesNullData(t *testing.T) {
	enc := Get()
	defer Put(enc)

	body := enc.Error(10004, "服务繁忙")
	if !strings.Contains(string(body), `"code":10004`) || !strings.Contains(string(body), `"data":null`) {
		t.Fatalf("body = %s", body)
	}
	if !json.Valid(body) {
		t.Fatalf("body is not valid JSON: %s", body)
	}
}

func TestErrorEscapesMsg(t *testing.T) {
	enc := Get()
	defer Put(enc)

	body := enc.Error(10000, "bad \"msg\"\n\t\x01")
	if !json.Valid(body) {
		t.Fatalf("body is not valid JSON: %s", body)
	}
}

func TestUnmarshalProtoAcceptsQuotedAndPlainInt64(t *testing.T) {
	for _, input := range []string{`"9007199254740993"`, `9007199254740993`} {
		var msg wrapperspb.Int64Value
		if err := UnmarshalProto([]byte(input), &msg); err != nil {
			t.Fatalf("UnmarshalProto(%s) error = %v", input, err)
		}
		if msg.GetValue() != 9007199254740993 {
			t.Fatalf("UnmarshalProto(%s) = %d", input, msg.GetValue())
		}
	}
}

func TestUnmarshalProtoIgnoresUnknownFields(t *testing.T) {
	var msg emptypb.Empty
	if err := UnmarshalProto([]byte(`{"unknown":true}`), &msg); err != nil {
		t.Fatalf("UnmarshalProto() error = %v", err)
	}
}

// TestUnmarshalProtoNestedMessage 覆盖嵌套消息：Any 内层是 Int64Value，
// 验证嵌套解析与 64 位整数按字符串传递。
func TestUnmarshalProtoNestedMessage(t *testing.T) {
	body := []byte(`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"9007199254740993"}`)

	var envelope anypb.Any
	if err := UnmarshalProto(body, &envelope); err != nil {
		t.Fatalf("UnmarshalProto() error = %v", err)
	}
	var inner wrapperspb.Int64Value
	if err := envelope.UnmarshalTo(&inner); err != nil {
		t.Fatalf("UnmarshalTo() error = %v", err)
	}
	if inner.GetValue() != 9007199254740993 {
		t.Fatalf("nested value = %d", inner.GetValue())
	}
}

// TestUnmarshalProtoNestedMessageRejectsInvalidValue 确认嵌套字段解析失败会返回错误。
func TestUnmarshalProtoNestedMessageRejectsInvalidValue(t *testing.T) {
	body := []byte(`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"abc"}`)

	var envelope anypb.Any
	if err := UnmarshalProto(body, &envelope); err == nil {
		t.Fatal("UnmarshalProto() error = nil, want error")
	}
}

func TestEnvelopeWireKeys(t *testing.T) {
	enc := Get()
	defer Put(enc)

	body, err := enc.Success(&emptypb.Empty{})
	if err != nil {
		t.Fatalf("Success() error = %v", err)
	}

	var keys map[string]json.RawMessage
	if err := json.Unmarshal(body, &keys); err != nil {
		t.Fatalf("unmarshal keys: %v", err)
	}
	for _, key := range []string{"code", "msg", "data", "timestamp"} {
		if _, ok := keys[key]; !ok {
			t.Fatalf("missing key %q in %s", key, body)
		}
	}
	if len(keys) != 4 {
		t.Fatalf("unexpected keys in %s", body)
	}
}
