package cache

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// parseDurationOr parses a Go duration string ("5m", "720h"); on empty input or
// a parse error it returns def.
func parseDurationOr(s string, def time.Duration) time.Duration {
	s = strings.TrimSpace(s)
	if s == "" {
		return def
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return def
	}
	return d
}

// sizeUnits maps a (case-insensitive) suffix to its multiplier. Both the
// decimal-looking (KB/MB/GB/TB) and IEC (KiB/MiB/GiB/TiB) spellings are treated
// as binary (1024-based), which is what operators expect from a disk cap.
var sizeUnits = []struct {
	suffix string
	mult   int64
}{
	{"TIB", 1 << 40}, {"TB", 1 << 40},
	{"GIB", 1 << 30}, {"GB", 1 << 30},
	{"MIB", 1 << 20}, {"MB", 1 << 20},
	{"KIB", 1 << 10}, {"KB", 1 << 10},
	{"B", 1},
}

// parseSize parses a human size such as "50GB", "512MiB" or a bare byte count.
// "", "0" and "unlimited" all parse to 0, meaning "no limit".
func parseSize(s string) (int64, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	if s == "" || s == "0" || s == "UNLIMITED" {
		return 0, nil
	}
	for _, u := range sizeUnits {
		if strings.HasSuffix(s, u.suffix) {
			num := strings.TrimSpace(strings.TrimSuffix(s, u.suffix))
			val, err := strconv.ParseFloat(num, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid size %q: %w", s, err)
			}
			return int64(val * float64(u.mult)), nil
		}
	}
	// Bare number => bytes.
	val, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q: %w", s, err)
	}
	return val, nil
}

// parseSizeOr is parseSize with a fallback for invalid/empty input.
func parseSizeOr(s string, def int64) int64 {
	v, err := parseSize(s)
	if err != nil {
		return def
	}
	return v
}
