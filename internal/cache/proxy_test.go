package cache

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"httpcached/internal/infra/config"

	"github.com/gofiber/fiber/v3"
)

func newTestService(t *testing.T, originURL string, cfg config.CacheConfig) *Service {
	t.Helper()
	store, err := newStore(t.TempDir(), parseSizeOr(cfg.Storage.MaxSize, 0), parseDurationOr(cfg.Storage.MaxAge, 0))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Sites = []config.SiteConfig{{
		Hosts:  []string{"example.com"},
		Routes: []config.RouteConfig{{Path: "/", Upstream: originURL}},
	}}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s := &Service{ctx: ctx, cancel: cancel, store: store, stats: &Stats{}, admission: newAdmissionFilter(cfg.Admission.WindowSize)}
	if err := s.rebuild(cfg); err != nil {
		t.Fatal(err)
	}
	s.downloader = newDownloader(store, func() *upstreamClient { return s.upstream.Load() }, ctx, s.stats)
	return s
}

func testApp(s *Service) *fiber.App {
	app := fiber.New()
	app.Get("/_cache/stats", s.handleStats)
	app.All("/*", s.handleProxy)
	return app
}

func doGet(t *testing.T, app *fiber.App, path string, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Host = "example.com"
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := app.Test(req, fiber.TestConfig{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("app.Test(%s): %v", path, err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp, body
}

// TestAdmissionFlow verifies cold→hot behaviour: with min_hits=2 the first
// request is a pass-through (PASS), the second populates the cache (MISS), and
// the third is served from disk (HIT) without touching the origin.
func TestAdmissionFlow(t *testing.T) {
	var hits int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("COLD-DATA"))
	}))
	defer origin.Close()

	s := newTestService(t, origin.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 2},
		Defaults:  config.PolicyConfig{TTL: "1h"},
	})
	app := testApp(s)

	want := []string{"PASS", "MISS", "HIT"}
	for i, w := range want {
		resp, body := doGet(t, app, "/cold.txt", nil)
		if got := resp.Header.Get(cacheHeader); got != w {
			t.Fatalf("request %d: X-Cache = %q, want %q", i+1, got, w)
		}
		if string(body) != "COLD-DATA" {
			t.Fatalf("request %d: body = %q", i+1, body)
		}
	}
	if h := atomic.LoadInt32(&hits); h != 2 {
		t.Fatalf("origin hit %d times, want 2 (PASS + MISS, HIT served from cache)", h)
	}
}

// TestImmutableImmediateCache verifies a rule with min_hits=1 caches on the
// first request (no warm-up needed for content-addressed artefacts).
func TestImmutableImmediateCache(t *testing.T) {
	var hits int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		_, _ = w.Write([]byte("0123456789"))
	}))
	defer origin.Close()

	s := newTestService(t, origin.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 2},
		Rules: []config.RuleConfig{{
			Name:   "immutable",
			Match:  config.MatchConfig{Ext: []string{"deb"}},
			Policy: config.PolicyConfig{Immutable: boolp(true), TTL: "720h", MinHits: intp(1)},
		}},
	})
	app := testApp(s)

	if resp, _ := doGet(t, app, "/pkg.deb", nil); resp.Header.Get(cacheHeader) != "MISS" {
		t.Fatalf("first deb request X-Cache = %q, want MISS", resp.Header.Get(cacheHeader))
	}
	if resp, body := doGet(t, app, "/pkg.deb", nil); resp.Header.Get(cacheHeader) != "HIT" || string(body) != "0123456789" {
		t.Fatalf("second deb request X-Cache = %q body = %q", resp.Header.Get(cacheHeader), body)
	}
	if h := atomic.LoadInt32(&hits); h != 1 {
		t.Fatalf("origin hit %d times, want 1", h)
	}

	// Range request served from the cached blob.
	resp, body := doGet(t, app, "/pkg.deb", map[string]string{"Range": "bytes=0-3"})
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("range status = %d, want 206", resp.StatusCode)
	}
	if string(body) != "0123" {
		t.Fatalf("range body = %q, want 0123", body)
	}
	if cr := resp.Header.Get("Content-Range"); cr != "bytes 0-3/10" {
		t.Fatalf("Content-Range = %q", cr)
	}
}

// TestRevalidation304 verifies a stale entry with an ETag is revalidated with a
// conditional GET and refreshed (not re-downloaded) when the origin says 304.
func TestRevalidation304(t *testing.T) {
	var hits, conditional int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		if r.Header.Get("If-None-Match") == `"v1"` {
			atomic.AddInt32(&conditional, 1)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("METADATA"))
	}))
	defer origin.Close()

	s := newTestService(t, origin.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 2},
		Rules: []config.RuleConfig{{
			Name:   "metadata",
			Match:  config.MatchConfig{PathRegex: `/meta$`},
			Policy: config.PolicyConfig{TTL: "30ms", Revalidate: boolp(true), MinHits: intp(1)},
		}},
	})
	app := testApp(s)

	if resp, _ := doGet(t, app, "/meta", nil); resp.Header.Get(cacheHeader) != "MISS" {
		t.Fatalf("first /meta X-Cache = %q, want MISS", resp.Header.Get(cacheHeader))
	}
	time.Sleep(50 * time.Millisecond) // let the 30ms TTL lapse

	resp, body := doGet(t, app, "/meta", nil)
	if resp.Header.Get(cacheHeader) != "REVALIDATED" {
		t.Fatalf("second /meta X-Cache = %q, want REVALIDATED", resp.Header.Get(cacheHeader))
	}
	if string(body) != "METADATA" {
		t.Fatalf("revalidated body = %q", body)
	}
	if atomic.LoadInt32(&conditional) != 1 {
		t.Fatalf("expected exactly 1 conditional request, got %d", conditional)
	}
}

// TestPassThroughContentType guards against fasthttp's phantom default
// Content-Type ("text/plain; charset=utf-8") being comma-joined onto the real
// value in pass-through mode. A strict client like pip rejects simple-index
// pages unless Content-Type is exactly "text/html", so the first (PASS)
// request must already carry the origin's header verbatim.
func TestPassThroughContentType(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte("<html></html>"))
	}))
	defer origin.Close()

	s := newTestService(t, origin.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 2},
	})
	app := testApp(s)

	resp, _ := doGet(t, app, "/simple/pkg/", nil)
	if got := resp.Header.Get(cacheHeader); got != "PASS" {
		t.Fatalf("X-Cache = %q, want PASS", got)
	}
	if got := resp.Header.Get("Content-Type"); got != "text/html" {
		t.Fatalf("Content-Type = %q, want exactly text/html (phantom default was joined)", got)
	}
}

func TestUnknownHostReturns404(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	defer origin.Close()
	s := newTestService(t, origin.URL, config.CacheConfig{})
	app := testApp(s)

	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Host = "nobody.example"
	resp, err := app.Test(req, fiber.TestConfig{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
}
