package mw

import "testing"

func TestBearerToken(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "standard", value: "Bearer token", want: "token"},
		{name: "case insensitive", value: "bearer token", want: "token"},
		{name: "raw token", value: "token", want: "token"},
		{name: "blank", value: "   ", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := BearerToken(tt.value); got != tt.want {
				t.Fatalf("BearerToken(%q) = %q, want %q", tt.value, got, tt.want)
			}
		})
	}
}
