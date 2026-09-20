package cache

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"httpcached/internal/infra/config"
)

func testDownloader(t *testing.T) (*downloader, *Store) {
	t.Helper()
	store, err := newStore(t.TempDir(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	up := buildUpstreamClient(config.UpstreamConfig{}, &Stats{})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	dl := newDownloader(store, func() *upstreamClient { return up }, ctx, ctx, &Stats{})
	return dl, store
}

// TestSingleFlightCoalescing is the core guarantee: many concurrent requests
// for the same uncached object cause exactly ONE origin fetch, and every
// requester receives the full, identical body.
func TestSingleFlightCoalescing(t *testing.T) {
	var hits atomic.Int32
	body := make([]byte, 200*1024)
	for i := range body {
		body[i] = byte(i % 251)
	}
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		time.Sleep(50 * time.Millisecond) // widen the in-flight window
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(200)
		_, _ = w.Write(body)
	}))
	defer origin.Close()

	dl, store := testDownloader(t)
	key := cacheKey("GET", "s", "u", "/file", "")
	pol := Policy{Cache: true, TTL: time.Hour, MinHits: 1}

	const N = 25
	start := make(chan struct{})
	results := make(chan []byte, N)
	errs := make(chan error, N)
	var wg sync.WaitGroup
	for range N {
		wg.Go(func() {
			<-start
			d := dl.start(key, fetchSpec{method: "GET", rawURL: origin.URL + "/file", header: http.Header{}, pol: pol})
			<-d.headerReady
			tr := d.newTailReader()
			data, err := io.ReadAll(tr)
			_ = tr.Close()
			if err != nil {
				errs <- err
				return
			}
			results <- data
		})
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		t.Fatalf("follower error: %v", err)
	}
	got := 0
	for data := range results {
		got++
		if !bytes.Equal(data, body) {
			t.Fatalf("follower got %d bytes, want %d", len(data), len(body))
		}
	}
	if got != N {
		t.Fatalf("got %d responses, want %d", got, N)
	}
	if h := hits.Load(); h != 1 {
		t.Fatalf("origin was hit %d times, want exactly 1", h)
	}

	if e := store.get(key); e == nil {
		t.Fatal("object should be cached after the fetch")
	} else if e.Size != int64(len(body)) {
		t.Fatalf("cached size = %d, want %d", e.Size, len(body))
	}
}

func TestDownloadNonCacheableStatus(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "nope", http.StatusNotFound)
	}))
	defer origin.Close()

	dl, store := testDownloader(t)
	key := cacheKey("GET", "s", "u", "/missing", "")
	d := dl.start(key, fetchSpec{method: "GET", rawURL: origin.URL + "/missing", header: http.Header{}, pol: Policy{Cache: true, TTL: time.Hour, MinHits: 1}})
	<-d.headerReady
	if d.status != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", d.status)
	}
	tr := d.newTailReader()
	_, _ = io.ReadAll(tr)
	_ = tr.Close()
	if store.get(key) != nil {
		t.Error("404 responses must not be cached")
	}
}

func TestDownloadOriginError(t *testing.T) {
	dl, _ := testDownloader(t)
	// Unroutable URL → connection error before any header.
	bad := "http://127.0.0.1:1/nope"
	if _, err := url.Parse(bad); err != nil {
		t.Fatal(err)
	}
	key := cacheKey("GET", "s", "u", "/err", "")
	d := dl.start(key, fetchSpec{method: "GET", rawURL: bad, header: http.Header{}, pol: Policy{Cache: true, TTL: time.Hour, MinHits: 1}})
	<-d.headerReady
	if d.headerErr == nil || d.status != 0 {
		t.Fatalf("expected origin error with status 0, got status=%d headerErr=%v", d.status, d.headerErr)
	}
	d.release()
}
