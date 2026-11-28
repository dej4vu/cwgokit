package mw

import (
	"testing"

	"github.com/cloudwego/hertz/pkg/app"
)

func TestClientIPFeedsHertzClientIP(t *testing.T) {
	c := app.NewContext(0)
	c.SetClientIPFunc(ClientIP)
	c.Request.Header.Set("X-Forwarded-For", "9.9.9.9, 120.235.205.113, 47.123.117.72")

	if got := c.ClientIP(); got != "120.235.205.113" {
		t.Fatalf("c.ClientIP() = %q, want %q", got, "120.235.205.113")
	}
}
