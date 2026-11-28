package iplocator

import (
	"os"
	"testing"
)

func TestLocationFormatting(t *testing.T) {
	tests := []struct {
		name   string
		region string
		want   string
	}{
		{name: "province and city", region: "中国|广东省|深圳市|电信", want: "广东省深圳市"},
		{name: "province only", region: "中国|广东省|0|电信", want: "广东省"},
		{name: "nation only", region: "美国|0|0|Level3", want: "美国"},
		{name: "empty", region: "0|0|0|0", want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatLocation(tt.region); got != tt.want {
				t.Fatalf("formatLocation(%q) = %q, want %q", tt.region, got, tt.want)
			}
		})
	}
}

func TestLocationPrivateAndInvalid(t *testing.T) {
	for _, ip := range []string{"127.0.0.1", "10.1.2.3", "172.20.0.8", "192.168.1.9"} {
		if got := Location(ip); got != "内网" {
			t.Fatalf("Location(%q) = %q, want 内网", ip, got)
		}
	}
	if got := Location("not-an-ip"); got != "" {
		t.Fatalf("Location(invalid) = %q, want empty", got)
	}
}

func TestShortLocationFormatting(t *testing.T) {
	tests := map[string]string{
		"中国|广东省|深圳市|电信":     "广东",
		"中国|广西壮族自治区|南宁市|电信": "广西壮族",
		"中国|香港特别行政区|0|0":    "香港",
		"美国|0|0|Level3":     "美国",
	}
	for region, want := range tests {
		if got := formatShortLocation(region); got != want {
			t.Fatalf("formatShortLocation(%q) = %q, want %q", region, got, want)
		}
	}
}

func TestLocationWithDB(t *testing.T) {
	path := os.Getenv("CWGOKIT_IP2REGION_DB")
	if path == "" {
		t.Skip("CWGOKIT_IP2REGION_DB not set")
	}
	if err := Init(path); err != nil {
		t.Fatalf("Init(%q): %v", path, err)
	}
	if got := Location("58.249.85.110"); got != "广东省广州市" {
		t.Fatalf("Location(58.249.85.110) = %q, want 广东省广州市", got)
	}
	if got := ShortLocation("58.249.85.110"); got != "广东" {
		t.Fatalf("ShortLocation(58.249.85.110) = %q, want 广东", got)
	}
	if got := Location("8.8.8.8"); got != "美国" {
		t.Fatalf("Location(8.8.8.8) = %q, want 美国", got)
	}
}
