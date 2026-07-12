package cache

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"httpcached/internal/infra/config"
)

// TestForwardingHeadersStripped reproduces the Tencent-mirror redirect loop: an
// origin (CDN) that sees X-Forwarded-Proto: http "corrects" the scheme by
// redirecting to the same URL, forever. With the forwarding headers stripped
// before contacting the origin, the request must succeed.
func TestForwardingHeadersStripped(t *testing.T) {
	var sawForwarded, sawRealIP bool
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Forwarded-Proto") != "" || r.Header.Get("Forwarded") != "" {
			sawForwarded = true
			// Behave like the misbehaving CDN: bounce to the "https" version,
			// which is the same URL again.
			http.Redirect(w, r, r.URL.String(), http.StatusMovedPermanently)
			return
		}
		if r.Header.Get("X-Real-IP") != "" || r.Header.Get("Via") != "" {
			sawRealIP = true
		}
		_, _ = w.Write([]byte("OK"))
	}))
	defer origin.Close()

	s := newTestService(t, origin.URL, config.CacheConfig{
		Upstream:  config.UpstreamConfig{FollowRedirects: true},
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults:  config.PolicyConfig{TTL: "1h"},
	})
	app := testApp(s)

	// Simulate a front nginx: proxy-chain headers on the inbound request.
	resp, body := doGet(t, app, "/gradle/gradle-8.11.1-bin.zip", map[string]string{
		"X-Forwarded-Proto": "http",
		"X-Forwarded-For":   "203.0.113.9",
		"X-Real-IP":         "203.0.113.9",
		"Forwarded":         "for=203.0.113.9;proto=http",
		"Via":               "1.1 nginx",
	})
	if resp.StatusCode != http.StatusOK || string(body) != "OK" {
		t.Fatalf("status=%d body=%q, want 200 OK", resp.StatusCode, body)
	}
	if sawForwarded {
		t.Error("X-Forwarded-Proto/Forwarded leaked to the origin")
	}
	if sawRealIP {
		t.Error("X-Real-IP/Via leaked to the origin")
	}
}

// TestRedirectLoopErrorNamesChain verifies that a genuine redirect loop fails
// with an error that lists the hop chain, so the log pinpoints the loop.
func TestRedirectLoopErrorNamesChain(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/loop", http.StatusFound)
	}))
	defer origin.Close()

	s := newTestService(t, origin.URL, config.CacheConfig{
		Upstream:  config.UpstreamConfig{FollowRedirects: true},
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults:  config.PolicyConfig{TTL: "1h"},
	})
	app := testApp(s)

	resp, body := doGet(t, app, "/loop", nil)
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status=%d, want 502", resp.StatusCode)
	}
	if !strings.Contains(string(body), "stopped after 10 redirects:") ||
		!strings.Contains(string(body), origin.URL+"/loop") {
		t.Fatalf("error should name the redirect chain, got: %q", body)
	}
}

// TestCustomUserAgent verifies the upstream.user_agent override, and that the
// client's own UA is forwarded when the override is unset.
func TestCustomUserAgent(t *testing.T) {
	var gotUA string
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.Header.Get("User-Agent")
		_, _ = w.Write([]byte("OK"))
	}))
	defer origin.Close()

	base := config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults:  config.PolicyConfig{TTL: "1h"},
	}

	t.Run("override", func(t *testing.T) {
		cfg := base
		cfg.Upstream = config.UpstreamConfig{UserAgent: "httpcached-test/1.0"}
		app := testApp(newTestService(t, origin.URL, cfg))
		doGet(t, app, "/ua-override.txt", map[string]string{"User-Agent": "Wget/1.25.0"})
		if gotUA != "httpcached-test/1.0" {
			t.Fatalf("origin saw UA %q, want override httpcached-test/1.0", gotUA)
		}
	})

	t.Run("forward-client-ua", func(t *testing.T) {
		app := testApp(newTestService(t, origin.URL, base))
		doGet(t, app, "/ua-forward.txt", map[string]string{"User-Agent": "Wget/1.25.0"})
		if gotUA != "Wget/1.25.0" {
			t.Fatalf("origin saw UA %q, want client's Wget/1.25.0", gotUA)
		}
	})
}
