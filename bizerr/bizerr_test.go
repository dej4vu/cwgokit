package bizerr

import (
	"errors"
	"fmt"
	"testing"

	"github.com/cloudwego/kitex/pkg/kerrors"
)

// projectCode 模拟业务方自己的错误码枚举（与 Code 是不同类型）。
type projectCode int32

func (c projectCode) Error() string               { return fmt.Sprintf("project code %d", int32(c)) }
func (c projectCode) BizStatusCode() int32        { return int32(c) }
func (c projectCode) BizMessage() string          { return "project message" }
func (c projectCode) BizExtra() map[string]string { return map[string]string{"k": "v"} }

// plainCode 只满足 ~int32，没有提供默认文案。
type plainCode int32

func TestCodeMetadata(t *testing.T) {
	if got := RecordNotFound.BizStatusCode(); got != 10007 {
		t.Fatalf("RecordNotFound.BizStatusCode() = %d, want 10007", got)
	}
	if got := RecordNotFound.String(); got != "RecordNotFound" {
		t.Fatalf("RecordNotFound.String() = %q", got)
	}
	if got := RecordNotFound.Message(); got != "record not found" {
		t.Fatalf("RecordNotFound.Message() = %q", got)
	}
	if got := Code(99999).String(); got != "Code(99999)" {
		t.Fatalf("unknown code String() = %q", got)
	}
	if got := Code(99999).Message(); got != "Code(99999)" {
		t.Fatalf("unknown code Message() = %q", got)
	}
	if RecordNotFound.BizMessage() != RecordNotFound.Message() {
		t.Fatal("BizMessage must match Message")
	}
	if RecordNotFound.BizExtra() != nil {
		t.Fatal("BizExtra must be nil for generic codes")
	}
}

func TestNew(t *testing.T) {
	err := New(Params)
	if code, msg, ok := From(err); !ok || code != int32(Params) || msg != Params.Message() {
		t.Fatalf("From(New(Params)) = %d, %q, %v", code, msg, ok)
	}

	err = New(Params, "手机号格式不正确")
	if _, msg, _ := From(err); msg != "手机号格式不正确" {
		t.Fatalf("custom message = %q", msg)
	}

	err = New(projectCode(30001), "custom")
	if code, msg, ok := From(err); !ok || code != 30001 || msg != "custom" {
		t.Fatalf("From(New(projectCode)) = %d, %q, %v", code, msg, ok)
	}
}

// TestNewDefaultMessage 锁定空 message 时按码值接口取默认文案的行为。
func TestNewDefaultMessage(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "builtin code", err: New(Params), want: Params.Message()},
		{name: "builtin code empty message", err: New(Params, ""), want: Params.Message()},
		{name: "project code", err: New(projectCode(30001)), want: "project message"},
		{name: "project code empty message", err: New(projectCode(30001), ""), want: "project message"},
		{name: "custom message wins", err: New(projectCode(30001), "custom"), want: "custom"},
		{name: "no message provider", err: New(plainCode(30003)), want: "Code(30003)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, msg, ok := From(tt.err)
			if !ok {
				t.Fatalf("From(%v) = false", tt.err)
			}
			if msg != tt.want {
				t.Fatalf("message = %q, want %q", msg, tt.want)
			}
		})
	}
}

// TestKitexInterfaces 锁定文档中关于 Kitex 接口实现的结论。
func TestKitexInterfaces(t *testing.T) {
	var code any = Params
	if _, ok := code.(kerrors.BizStatusErrorIface); !ok {
		t.Fatal("Code must implement BizStatusErrorIface")
	}
	if _, ok := code.(kerrors.GRPCStatusIface); ok {
		t.Fatal("Code must not implement GRPCStatusIface")
	}

	err := New(Params, "bad request")
	if _, ok := err.(kerrors.BizStatusErrorIface); !ok {
		t.Fatal("New must return a BizStatusErrorIface")
	}
	if _, ok := err.(kerrors.GRPCStatusIface); !ok {
		t.Fatal("New must return a GRPCStatusIface")
	}

	plain := kerrors.NewBizStatusError(int32(Params), "bad request")
	if _, ok := plain.(kerrors.GRPCStatusIface); ok {
		t.Fatal("NewBizStatusError must not implement GRPCStatusIface")
	}
}

func TestNewWithExtra(t *testing.T) {
	err := NewWithExtra(TooManyRequest, map[string]string{"retry_after_seconds": "3"})
	bizErr, ok := kerrors.FromBizStatusError(err)
	if !ok {
		t.Fatalf("FromBizStatusError(%v) = false", err)
	}
	if bizErr.BizStatusCode() != int32(TooManyRequest) {
		t.Fatalf("code = %d", bizErr.BizStatusCode())
	}
	if bizErr.BizExtra()["retry_after_seconds"] != "3" {
		t.Fatalf("extra = %v", bizErr.BizExtra())
	}

	err = NewWithExtra(projectCode(30001), map[string]string{"k": "v"})
	bizErr, ok = kerrors.FromBizStatusError(err)
	if !ok {
		t.Fatalf("FromBizStatusError(%v) = false", err)
	}
	if bizErr.BizMessage() != "project message" {
		t.Fatalf("message = %q", bizErr.BizMessage())
	}
}

func TestIs(t *testing.T) {
	tests := []struct {
		name string
		err  error
		code Code
		want bool
	}{
		{name: "nil", err: nil, code: Params, want: false},
		{name: "plain error", err: errors.New("boom"), code: Params, want: false},
		{name: "code value", err: RecordNotFound, code: RecordNotFound, want: true},
		{name: "wrapped code value", err: fmt.Errorf("dao: %w", RecordNotFound), code: RecordNotFound, want: true},
		{name: "biz error", err: New(TooManyRequest), code: TooManyRequest, want: true},
		{name: "wrapped biz error", err: fmt.Errorf("rpc: %w", New(TooManyRequest)), code: TooManyRequest, want: true},
		{name: "different code", err: New(Params), code: ServiceErr, want: false},
		{name: "cross type", err: projectCode(10007), code: RecordNotFound, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Is(tt.err, tt.code); got != tt.want {
				t.Fatalf("Is(%v, %v) = %v, want %v", tt.err, tt.code, got, tt.want)
			}
		})
	}
}

func TestFrom(t *testing.T) {
	code, msg, ok := From(fmt.Errorf("wrap: %w", projectCode(30002)))
	if !ok || code != 30002 || msg != "project message" {
		t.Fatalf("From(projectCode) = %d, %q, %v", code, msg, ok)
	}
	if code, msg, ok := From(errors.New("boom")); ok || code != 0 || msg != "" {
		t.Fatalf("From(non-biz) = %d, %q, %v", code, msg, ok)
	}
}

func TestErrorsIs(t *testing.T) {
	err := fmt.Errorf("dao: %w", RecordNotFound)
	if !errors.Is(err, RecordNotFound) {
		t.Fatalf("errors.Is(%v, RecordNotFound) = false", err)
	}
	if errors.Is(err, Params) {
		t.Fatalf("errors.Is(%v, Params) = true", err)
	}
	if errors.Is(New(RecordNotFound), RecordNotFound) {
		t.Fatal("errors.Is(New(code), code) = true; use bizerr.Is for constructed errors")
	}
}
