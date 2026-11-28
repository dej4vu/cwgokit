package logx

import (
	"strings"
	"testing"
)

func TestFormatJSONPayloadRedactsSensitiveFields(t *testing.T) {
	body := []byte(`{"phone":"13800001234","sms_code":"123456","access_token":"token-1","code":0,` +
		`"nickname":"new-nickname","url":"https://example.com/signed",` +
		`"payForm":"<form>signed</form>","sign":"sig-1",` +
		`"data":{"refreshToken":"token-2","upload_url":"https://example.com/put","items":[{"password":"p"}]}}`)

	got := FormatJSONPayload(body, "application/json; charset=utf-8", 2048)
	for _, leaked := range []string{
		"13800001234", "123456", "token-1", "token-2",
		"<form>signed</form>", "sig-1", `"password":"p"`,
	} {
		if strings.Contains(got, leaked) {
			t.Fatalf("FormatJSONPayload() leaked %q: %s", leaked, got)
		}
	}
	for _, want := range []string{
		`"phone":"138****1234"`,
		`"sms_code":"***"`,
		`"access_token":"***"`,
		`"payForm":"***"`,
		`"sign":"***"`,
		`"code":0`,
		`"nickname":"new-nickname"`,
		`"url":"https://example.com/signed"`,
		`"upload_url":"https://example.com/put"`,
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("FormatJSONPayload() = %s, want it to contain %s", got, want)
		}
	}
}

func TestFormatJSONPayloadRejectsNonJSON(t *testing.T) {
	if got := FormatJSONPayload([]byte("phone=13800001234"), "application/x-www-form-urlencoded", 2048); got != "not json" {
		t.Fatalf("FormatJSONPayload() = %q, want %q", got, "not json")
	}
	if got := FormatJSONPayload([]byte("{bad"), "application/json", 2048); strings.Contains(got, "bad") {
		t.Fatalf("FormatJSONPayload() leaked invalid body: %s", got)
	}
}

func TestFormatJSONPayloadTruncates(t *testing.T) {
	body := []byte(`{"content":"` + strings.Repeat("a", 100) + `"}`)
	got := FormatJSONPayload(body, "application/json", 32)
	if !strings.Contains(got, "truncated") {
		t.Fatalf("FormatJSONPayload() = %q, want truncation marker", got)
	}
}

func TestFormatJSONPayloadRejectsOversizedJSON(t *testing.T) {
	body := []byte(`{"content":"` + strings.Repeat("a", maxJSONLogParseSize) + `"}`)
	got := FormatJSONPayload(body, "application/json", 2048)
	if !strings.Contains(got, "too large") {
		t.Fatalf("FormatJSONPayload() = %q, want size marker", got)
	}
}
