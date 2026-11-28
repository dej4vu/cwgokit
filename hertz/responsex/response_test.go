package responsex

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/dej4vu/cwgokit/bizerr"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func perform(t *testing.T, handler func(c *app.RequestContext)) string {
	t.Helper()
	h := server.New()
	h.GET("/r", func(_ context.Context, c *app.RequestContext) { handler(c) })
	return ut.PerformRequest(h.Engine, "GET", "/r", nil).Body.String()
}

func TestSendSuccessResponseEncodesProtoJSON(t *testing.T) {
	msg, err := structpb.NewStruct(map[string]any{
		"userId":   "9007199254740993",
		"nickname": "小陈",
	})
	if err != nil {
		t.Fatal(err)
	}
	body := perform(t, func(c *app.RequestContext) {
		SendSuccessResponse(context.Background(), c, 200, msg)
	})
	for _, want := range []string{`"code":0`, `"msg":"OK"`, `"userId":"9007199254740993"`, `"nickname":"小陈"`, `"timestamp":"`} {
		if !strings.Contains(body, want) {
			t.Fatalf("body missing %s: %s", want, body)
		}
	}
}

func TestSendSuccessResponseWritesNullForNilData(t *testing.T) {
	var typedNil *emptypb.Empty
	for _, data := range []any{nil, typedNil} {
		body := perform(t, func(c *app.RequestContext) {
			SendSuccessResponse(context.Background(), c, 200, data)
		})
		if !strings.Contains(body, `"data":null`) {
			t.Fatalf("Success(%T) body = %s", data, body)
		}
	}
}

// TestSendBindErrorResponseAlwaysReportsParams 覆盖 hertz 与 protojson 的各类
// 绑定错误：无论文案是否含 invalid/required，都固定返回参数错误。
func TestSendBindErrorResponseAlwaysReportsParams(t *testing.T) {
	cases := map[string]error{
		"protojson invalid value":  errors.New(`bind body failed, err=proto: (line 1:16): invalid value for int64 field characterId: "abc"`),
		"protojson unexpected tok": errors.New(`bind body failed, err=proto: syntax error (line 1:26): unexpected token "oops"`),
		"protojson duplicate":      errors.New(`bind body failed, err=proto: (line 1:18): duplicate field "characterId"`),
		"protojson eof":            errors.New(`bind body failed, err=proto: unexpected EOF`),
		"unsupported content type": errors.New(`unsupported bind content-type for 'text/plain'`),
		"query parse":              errors.New(`unable to decode '"7"' as int64: strconv.ParseInt: parsing "\"7\"": invalid syntax`),
		"query required":           errors.New(`'characterId' field is a 'required' parameter, but the request does not have this parameter`),
	}
	for name, err := range cases {
		t.Run(name, func(t *testing.T) {
			body := perform(t, func(c *app.RequestContext) { SendBindErrorResponse(context.Background(), c, err) })
			if !strings.Contains(body, `"code":10000`) || !strings.Contains(body, `"msg":"请求参数不合法"`) {
				t.Fatalf("bind error should map to params: %s", body)
			}
		})
	}
}

// TestSendErrResponseIgnoresMessageText 锁定：非业务错误不看文案，一律繁忙。
func TestSendErrResponseIgnoresMessageText(t *testing.T) {
	cases := map[string]error{
		"rpc timeout":              errors.New(`rpc error: code = 1005 desc = dial tcp 10.0.0.1:8000: i/o timeout`),
		"rpc refused":              errors.New(`rpc error: code = 1004 desc = connection refused`),
		"server bug with invalid":  errors.New(`postgres: invalid input syntax for type uuid`),
		"server bug with required": errors.New(`redis: required key missing`),
		"context canceled":         context.Canceled,
	}
	for name, err := range cases {
		t.Run(name, func(t *testing.T) {
			body := perform(t, func(c *app.RequestContext) { SendErrResponse(context.Background(), c, 400, err) })
			if !strings.Contains(body, `"code":10004`) || !strings.Contains(body, `"msg":"服务繁忙，请稍后再试"`) {
				t.Fatalf("non-biz error should map to busy regardless of text: %s", body)
			}
		})
	}
}

// TestSendErrResponsePassesThroughBizError 覆盖两种业务错误形态（含 wrapped）。
func TestSendErrResponsePassesThroughBizError(t *testing.T) {
	cases := map[string]struct {
		err  error
		code string
	}{
		"bizerr value":        {bizerr.RecordNotFound, `"code":10007`},
		"bizerr wrapped":      {fmt.Errorf(`dao: %w`, bizerr.RecordNotFound), `"code":10007`},
		"kerrors biz":         {bizerr.New(bizerr.TooManyRequest), `"code":10003`},
		"kerrors biz wrapped": {fmt.Errorf(`call user rpc: %w`, bizerr.New(bizerr.TooManyRequest)), `"code":10003`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			body := perform(t, func(c *app.RequestContext) { SendErrResponse(context.Background(), c, 400, tc.err) })
			if !strings.Contains(body, tc.code) {
				t.Fatalf("biz code should pass through, want %s: %s", tc.code, body)
			}
		})
	}
}

// TestSendErrResponseNilIsNoop 防止 err=nil 时 panic。
func TestSendErrResponseNilIsNoop(t *testing.T) {
	h := server.New()
	h.GET("/r", func(_ context.Context, c *app.RequestContext) { SendErrResponse(context.Background(), c, 400, nil) })
	if resp := ut.PerformRequest(h.Engine, "GET", "/r", nil); resp.Code != 200 {
		t.Fatalf("status = %d, want 200", resp.Code)
	}
}

func TestBindConfigIsIdempotent(t *testing.T) {
	first := BindConfig()
	for i := 0; i < 3; i++ {
		if BindConfig() != first {
			t.Fatal("BindConfig() must return the same instance")
		}
	}
}

// TestBindConfigRoute 用 Well-Known 类型走一遍 BindAndValidate，确认 option 形态下
// protojson 绑定生效：Int64Value 的 JSON 表示是裸标量，同时接受字符串与数字。
func TestBindConfigRoute(t *testing.T) {
	h := server.New(server.WithBindConfig(BindConfig()))
	h.POST("/bind", func(_ context.Context, c *app.RequestContext) {
		var req wrapperspb.Int64Value
		if err := c.BindAndValidate(&req); err != nil {
			c.String(400, "%v", err)
			return
		}
		c.String(200, "%d", req.GetValue())
	})
	cases := []struct {
		name string
		body string
		code int
		want string
	}{
		{"quoted int64", `"9007199254740993"`, 200, "9007199254740993"},
		{"plain int64", `9007199254740993`, 200, "9007199254740993"},
		{"invalid int64", `"abc"`, 400, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := ut.PerformRequest(h.Engine, "POST", "/bind",
				&ut.Body{Body: strings.NewReader(tc.body), Len: len(tc.body)},
				ut.Header{Key: "Content-Type", Value: "application/json"})
			if resp.Code != tc.code {
				t.Fatalf("got %d %q, want %d %q", resp.Code, resp.Body.String(), tc.code, tc.want)
			}
			if tc.code == 200 && strings.TrimSpace(resp.Body.String()) != tc.want {
				t.Fatalf("value = %q, want %q", resp.Body.String(), tc.want)
			}
		})
	}
}
