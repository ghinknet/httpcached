package cache

import (
	"testing"
	"time"
)

func TestParseSize(t *testing.T) {
	cases := []struct {
		in   string
		want int64
	}{
		{"", 0},
		{"0", 0},
		{"unlimited", 0},
		{"1024", 1024},
		{"1KB", 1 << 10},
		{"1KiB", 1 << 10},
		{"512MB", 512 << 20},
		{"50GB", 50 << 30},
		{"2GiB", 2 << 30},
	}
	for _, c := range cases {
		got, err := parseSize(c.in)
		if err != nil {
			t.Errorf("parseSize(%q) error: %v", c.in, err)
			continue
		}
		if got != c.want {
			t.Errorf("parseSize(%q) = %d, want %d", c.in, got, c.want)
		}
	}
	if _, err := parseSize("12XB"); err == nil {
		t.Error("parseSize(12XB) should error")
	}
}

func TestParseDurationOr(t *testing.T) {
	if d := parseDurationOr("5m", time.Hour); d != 5*time.Minute {
		t.Errorf("got %v", d)
	}
	if d := parseDurationOr("", time.Hour); d != time.Hour {
		t.Errorf("empty should fall back, got %v", d)
	}
	if d := parseDurationOr("garbage", time.Hour); d != time.Hour {
		t.Errorf("bad should fall back, got %v", d)
	}
}
