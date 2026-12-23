package mw

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/hlog"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/google/uuid"
)

func TestAccessLogIncludesRequestContextAndRedactsBody(t *testing.T) {
	var logs bytes.Buffer
	hlog.SetOutput(&logs)
	defer hlog.SetOutput(os.Stdout)

	h := server.New()
	h.Use(NewAccessLog()...)
	h.POST("/v1/user/get", func(_ context.Context, c *app.RequestContext) {
		c.JSON(200, map[string]any{
			"code": 0,
			"data": map[string]any{"access_token": "resp-token", "phone": "13800001234"},
		})
	})

	body := `{"phone":"13800001234","sms_code":"123456"}`
	ut.PerformRequest(h.Engine, "POST", "/v1/user/get?from=test",
		&ut.Body{Body: strings.NewReader(body), Len: len(body)},
		ut.Header{Key: "Content-Type", Value: "application/json"},
		ut.Header{Key: "X-Request-Id", Value: "req-1"},
		ut.Header{Key: "X-Forwarded-For", Value: "203.0.113.9"},
		ut.Header{Key: "platform", Value: "ios"},
		ut.Header{Key: "deviceId", Value: "test-device"},
		ut.Header{Key: "appVersion", Value: "1.0.0"},
	)

	got := logs.String()
	t.Logf("access log: %s", got)
	for _, want := range []string{
		"[req-1]",
		"POST /v1/user/get from=test",
		"ipLocation=",
		"platform=ios deviceId=test-device appVersion=1.0.0",
		`reqBody:[{"phone":"138****1234","sms_code":"***"}]`,
		`resBody:[{"code":0,"data":{"access_token":"***","phone":"138****1234"}}]`,
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("access log = %q, want it to contain %q", got, want)
		}
	}
	for _, leaked := range []string{"123456", "resp-token", "13800001234"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("access log leaked %q: %s", leaked, got)
		}
	}
	if strings.Contains(got, "xff=") {
		t.Fatalf("access log should not contain xff: %s", got)
	}
}

func TestNewRequestID(t *testing.T) {
	if got := newRequestID(" client-request-id "); got != "client-request-id" {
		t.Fatalf("newRequestID() = %q, want %q", got, "client-request-id")
	}
	for _, value := range []string{"", "bad id", strings.Repeat("x", maxRequestIDLength+1)} {
		got := newRequestID(value)
		if err := uuid.Validate(got); err != nil {
			t.Fatalf("newRequestID(%q) = %q, want generated UUID: %v", value, got, err)
		}
	}
}

func TestAccessLogUsesTrustedProxyHop(t *testing.T) {
	var logs bytes.Buffer
	hlog.SetOutput(&logs)
	defer hlog.SetOutput(os.Stdout)

	h := server.New()
	h.Use(NewAccessLog()...)
	h.GET("/ip", func(_ context.Context, c *app.RequestContext) {
		c.String(200, "ok")
	})

	ut.PerformRequest(h.Engine, "GET", "/ip", nil,
		ut.Header{Key: "X-Forwarded-For", Value: "9.9.9.9, 203.0.113.9, 47.123.117.94"},
	)

	if got := logs.String(); !strings.Contains(got, "ip=203.0.113.9 ") {
		t.Fatalf("access log should use the trusted-proxy hop, got: %s", got)
	}
}

func TestAccessLogWithOptions(t *testing.T) {
	var logs bytes.Buffer
	hlog.SetOutput(&logs)
	defer hlog.SetOutput(os.Stdout)

	h := server.New()
	h.Use(NewAccessLogWithOptions([]string{"X-Tenant"})...)
	h.GET("/tenant", func(_ context.Context, c *app.RequestContext) {
		c.String(200, "ok")
	})

	ut.PerformRequest(h.Engine, "GET", "/tenant", nil,
		ut.Header{Key: "X-Tenant", Value: "acme"},
	)

	got := logs.String()
	if !strings.Contains(got, "X-Tenant=acme") {
		t.Fatalf("access log missing configured header: %s", got)
	}
	if strings.Contains(got, "platform=") {
		t.Fatalf("access log should not contain default headers when overridden: %s", got)
	}
}

func TestAccessLogWithMaxResponseBodyLogSize(t *testing.T) {
	body := `{"payload":"` + strings.Repeat("a", 700) + `"}`
	tests := []struct {
		name          string
		option        AccessLogOption
		wantTruncated bool
	}{
		{
			name:          "default limit",
			wantTruncated: true,
		},
		{
			name:          "custom larger limit",
			option:        WithMaxResponseBodyLogSize(len(body) + 1),
			wantTruncated: false,
		},
		{
			name:          "custom smaller limit",
			option:        WithMaxResponseBodyLogSize(64),
			wantTruncated: true,
		},
		{
			name:          "non-positive keeps default",
			option:        WithMaxResponseBodyLogSize(0),
			wantTruncated: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var logs bytes.Buffer
			hlog.SetOutput(&logs)
			defer hlog.SetOutput(os.Stdout)

			h := server.New()
			if test.option != nil {
				h.Use(NewAccessLog(test.option)...)
			} else {
				h.Use(NewAccessLog()...)
			}
			h.GET("/payload", func(_ context.Context, c *app.RequestContext) {
				c.Data(200, "application/json", []byte(body))
			})

			ut.PerformRequest(h.Engine, "GET", "/payload", nil)

			got := logs.String()
			truncatedMarker := fmt.Sprintf("...(truncated, total %d bytes)", len(body))
			if test.wantTruncated {
				if !strings.Contains(got, truncatedMarker) {
					t.Fatalf("access log should contain %q: %s", truncatedMarker, got)
				}
				return
			}
			if strings.Contains(got, "truncated") || !strings.Contains(got, body) {
				t.Fatalf("access log should contain the full response body: %s", got)
			}
		})
	}
}
