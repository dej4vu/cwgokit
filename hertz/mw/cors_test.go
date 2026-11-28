package mw

import (
	"context"
	"testing"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/stretchr/testify/assert"
)

func performPreflight(t *testing.T, allowOrigins []string, origin string) *ut.ResponseRecorder {
	t.Helper()
	h := server.New()
	h.Use(NewCORS(allowOrigins)...)
	h.GET("/x", func(_ context.Context, c *app.RequestContext) {
		c.String(200, "ok")
	})
	return ut.PerformRequest(h.Engine, "OPTIONS", "/x", nil,
		ut.Header{Key: "Origin", Value: origin},
		ut.Header{Key: "Access-Control-Request-Method", Value: "GET"},
	)
}

func TestCORSWildcardDisablesCredentials(t *testing.T) {
	resp := performPreflight(t, nil, "https://a.example")
	assert.Equal(t, "*", resp.Header().Get("Access-Control-Allow-Origin"))
	assert.Empty(t, resp.Header().Get("Access-Control-Allow-Credentials"))
}

func TestCORSExplicitOriginAllowsCredentials(t *testing.T) {
	resp := performPreflight(t, []string{"https://a.example"}, "https://a.example")
	assert.Equal(t, "https://a.example", resp.Header().Get("Access-Control-Allow-Origin"))
	assert.Equal(t, "true", resp.Header().Get("Access-Control-Allow-Credentials"))
}

func TestCORSRejectsUnknownOrigin(t *testing.T) {
	resp := performPreflight(t, []string{"https://a.example"}, "https://b.example")
	assert.Empty(t, resp.Header().Get("Access-Control-Allow-Origin"))
}
