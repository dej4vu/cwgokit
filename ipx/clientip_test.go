package ipx

import "testing"

func TestResolve(t *testing.T) {
	cases := []struct {
		name         string
		forwardedFor string
		realIP       string
		remoteAddr   string
		want         string
	}{
		{
			name:         "cdn appends client and nginx appends its peer",
			forwardedFor: "120.235.205.113, 47.123.117.72",
			realIP:       "47.123.117.72",
			remoteAddr:   "172.21.0.1:53218",
			want:         "120.235.205.113",
		},
		{
			name:         "forged chain prefix is discarded",
			forwardedFor: "9.9.9.9, 183.46.71.16, 47.123.117.94",
			realIP:       "47.123.117.94",
			remoteAddr:   "172.21.0.1:53218",
			want:         "183.46.71.16",
		},
		{
			name:         "single xff entry is used as is",
			forwardedFor: "120.235.205.56",
			realIP:       "101.132.62.171",
			want:         "120.235.205.56",
		},
		{
			name:         "trailing comma from cdn",
			forwardedFor: "120.235.205.113, ",
			want:         "120.235.205.113",
		},
		{
			name:   "fallback to x-real-ip",
			realIP: " 5.6.7.8 ",
			want:   "5.6.7.8",
		},
		{
			name:       "fallback to remote addr without port",
			remoteAddr: "203.0.113.9:44321",
			want:       "203.0.113.9",
		},
		{
			name:         "ipv6 with brackets and port",
			forwardedFor: "[2001:db8::1]:51234, 47.123.117.68",
			want:         "2001:db8::1",
		},
		{
			name:         "ipv4 mapped ipv6 is normalized",
			forwardedFor: "::ffff:1.2.3.4, 47.123.117.68",
			want:         "1.2.3.4",
		},
		{
			name:         "invalid entries are ignored",
			forwardedFor: "unknown, 1.2.3.4, 47.123.117.68",
			want:         "1.2.3.4",
		},
		{
			name:         "garbage only falls through",
			forwardedFor: "unknown",
			realIP:       "not-an-ip",
			remoteAddr:   "172.21.0.1:1234",
			want:         "172.21.0.1",
		},
		{
			name: "nothing available",
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Resolve(tc.forwardedFor, tc.realIP, tc.remoteAddr); got != tc.want {
				t.Fatalf("Resolve(%q, %q, %q) = %q, want %q",
					tc.forwardedFor, tc.realIP, tc.remoteAddr, got, tc.want)
			}
		})
	}
}

func TestNormalize(t *testing.T) {
	cases := map[string]string{
		"1.2.3.4":          "1.2.3.4",
		" 1.2.3.4 ":        "1.2.3.4",
		"1.2.3.4:5678":     "1.2.3.4",
		`"1.2.3.4"`:        "1.2.3.4",
		"2001:db8::1":      "2001:db8::1",
		"[2001:db8::1]":    "2001:db8::1",
		"[2001:db8::1]:80": "2001:db8::1",
		"fe80::1%en0":      "fe80::1",
		"::ffff:1.2.3.4":   "1.2.3.4",
		"999.1.1.1":        "",
		"example.com":      "",
		"":                 "",
		"1.2.3.4, 5.6.7.8": "",
		"2001:db8::1:8080": "2001:db8::1:8080",
		"64:ff9b::102:304": "64:ff9b::102:304",
	}
	for input, want := range cases {
		if got := Normalize(input); got != want {
			t.Fatalf("Normalize(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestResolveWithHops(t *testing.T) {
	forwardedFor := "9.9.9.9, 183.46.71.16, 47.123.117.94"
	cases := []struct {
		hops int
		want string
	}{
		{0, "47.123.117.94"},
		{1, "183.46.71.16"},
		{2, "9.9.9.9"},
		{3, "9.9.9.9"},
		{-1, "47.123.117.94"},
	}
	for _, tc := range cases {
		if got := ResolveWithHops(forwardedFor, "", "", tc.hops); got != tc.want {
			t.Fatalf("ResolveWithHops(hops=%d) = %q, want %q", tc.hops, got, tc.want)
		}
	}
	if got := Resolve(forwardedFor, "", ""); got != "183.46.71.16" {
		t.Fatalf("Resolve() = %q, want the second-to-last entry", got)
	}
}
