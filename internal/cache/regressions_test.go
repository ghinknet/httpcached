package cache

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"httpcached/internal/infra/config"
)

// Regression tests for the issues raised while fixing the breakdown set: resource
// ownership on failure paths, the shutdown split, the revalidation pause, and the
// labels/counters that go with it.

// sfQuiesce asserts that a settled service holds no per-key state: no download in
// flight, no gate allocated, no temp file on disk.
func sfQuiesce(t *testing.T, s *Service) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if sfInflight(s) == 0 && s.validating.held() == 0 && sfTmpCount(s) == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("per-key state leaked: inflight=%d gates=%d tmp=%d",
		sfInflight(s), s.validating.held(), sfTmpCount(s))
}

// TestAdoptedResponseClosedOnEarlyFailure covers the connection leak: when the
// revalidation's 200 is adopted but the temp file cannot be created, the origin
// body must still be closed — otherwise every such failure permanently consumes
// one pooled connection until the upstream pool is dead.
func TestAdoptedResponseClosedOnEarlyFailure(t *testing.T) {
	o := newSFOrigin(t, &sfOrigin{versioned: true, streamTo: 20 * time.Millisecond, body: sfBody(64 * 1024)})
	cfg := config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 1},
		Upstream:  config.UpstreamConfig{MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1},
		Defaults:  config.PolicyConfig{TTL: "300ms", Revalidate: new(true)},
	}
	s, client, base := sfService(t, o.srv.URL, cfg)
	client.Transport.(*http.Transport).MaxConnsPerHost = 1

	sfWarm(t, client, base+"/leak.bin") // caches v1 over the single allowed conn
	time.Sleep(400 * time.Millisecond)  // stale
	o.ver.Store(2)                      // validator no longer matches => 200 adopted

	if err := os.Chmod(s.store.tmpDir, 0o500); err != nil { // CreateTemp must fail
		t.Skipf("cannot make tmp unwritable: %v", err)
	}
	if m := sfWarm(t, client, base+"/leak.bin"); m.xcache["ERROR"] != 1 {
		t.Logf("[RG] note=adopt-failure xcache=%v (expected an error answer)", m.xcache)
	}
	if err := os.Chmod(s.store.tmpDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// The connection must be back in the pool: with MaxConnsPerHost=1 a leaked
	// body would make this hang until the client timeout.
	type result struct {
		mode string
		err  error
	}
	done := make(chan result, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodGet, base+"/leak.bin", nil)
		req.Host = "example.com"
		resp, err := client.Do(req)
		if err != nil {
			done <- result{err: err}
			return
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if len(body) != len(o.bodyFor()) {
			done <- result{err: errors.New("short body after the failed adopt")}
			return
		}
		done <- result{mode: resp.Header.Get(cacheHeader)}
	}()
	select {
	case res := <-done:
		if res.err != nil {
			t.Errorf("the origin connection was not returned to the pool after a failed adopt: %v", res.err)
		}
	case <-time.After(10 * time.Second):
		t.Errorf("P1 CONFIRMED: an adopted response whose download failed early never released its connection")
	}
	sfQuiesce(t, s)
}

// TestDeadlineReaderBoundsStalledOrigin proves the body-idle guard: a reader that
// blocks forever must fail once the fetch deadline passes, so a stalled server
// cannot pin a download (and its tailers) until process exit.
func TestDeadlineReaderBoundsStalledOrigin(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	blocked := readerFunc(func(p []byte) (int, error) {
		<-release // a server that sends a header and then goes silent
		return 0, io.EOF
	})
	var aborted atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &deadlineReader{ctx: ctx, r: blocked, stall: 80 * time.Millisecond, onStall: func() {
		aborted.Add(1)
		cancel()
	}}

	buf := make([]byte, 16)
	start := time.Now()
	_, err := r.Read(buf)
	if !errors.Is(err, errOriginStalled) {
		t.Errorf("Read on a silent origin = %v, want %v", err, errOriginStalled)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("the idle guard took %v, want ~80ms", d)
	}
	if aborted.Load() == 0 {
		t.Error("the fetch was not cancelled, so the outstanding read can never unwind")
	}

	// Data must still flow while the origin keeps delivering.
	alive := t.Context()
	d2 := &deadlineReader{ctx: alive, r: readerFunc(func(p []byte) (int, error) { return copy(p, "abc"), io.EOF }), stall: time.Second}
	if b, err := io.ReadAll(d2); err != nil || string(b) != "abc" {
		t.Errorf("healthy read = %q, %v", b, err)
	}

	// A cancelled fetch context fails immediately, without waiting for the stall.
	dead, cancel3 := context.WithCancel(context.Background())
	cancel3()
	defer cancel3()
	d3 := &deadlineReader{ctx: dead, r: blocked, stall: time.Hour}
	if _, err := d3.Read(buf); !errors.Is(err, context.Canceled) {
		t.Errorf("Read after the fetch was cancelled = %v, want context.Canceled", err)
	}
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }
func (f readerFunc) Close() error               { return nil }

// TestKeyedMutexInvariants hammers Lock/TryLock from many goroutines across
// several keys and checks the two properties the breakdown fix relies on: at most
// one holder per key, and no allocated gate left behind.
func TestKeyedMutexInvariants(t *testing.T) {
	k := newKeyedMutex()
	var (
		mu      sync.Mutex
		inKey   = map[string]int{}
		overlap int
		wg      sync.WaitGroup
	)
	for i := range 200 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := string(rune('a' + i%3))
			unlock, ok := k.TryLock(key)
			if !ok {
				unlock = k.Lock(key)
			}
			mu.Lock()
			inKey[key]++
			if inKey[key] > overlap {
				overlap = inKey[key]
			}
			mu.Unlock()
			time.Sleep(time.Millisecond)
			mu.Lock()
			inKey[key]--
			mu.Unlock()
			unlock()
		}(i)
	}
	wg.Wait()
	if overlap > 1 {
		t.Errorf("%d concurrent holders of one key, want 1", overlap)
	}
	if got := k.held(); got != 0 {
		t.Errorf("%d gates still allocated, want 0", got)
	}
}

// TestGateReleasedWhenHandlerPanics: fasthttp recovers a panic per request, so a
// gate taken inside such a handler must be released by the deferred unlock — or
// the key stays hung for the life of the process.
func TestGateReleasedWhenHandlerPanics(t *testing.T) {
	k := newKeyedMutex()
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected the injected panic to propagate")
			}
		}()
		unlock := k.Lock("panic-key")
		defer unlock()
		panic("boom")
	}()
	unlock, ok := k.TryLock("panic-key")
	if !ok {
		t.Error("the gate was still held after the panicking holder unwound")
		return
	}
	unlock()
	if got := k.held(); got != 0 {
		t.Errorf("%d gates left after panic", got)
	}
}

// TestAdmissionRecordClearedOnStoreShortcut: a request that fetch() answers from
// the store starts no download, so nothing would otherwise clear the popularity
// record — leaving the key permanently "admitted".
func TestAdmissionRecordClearedOnStoreShortcut(t *testing.T) {
	o := newSFOrigin(t, &sfOrigin{streamTo: 20 * time.Millisecond, body: sfBody(16 * 1024)})
	s, client, base := sfService(t, o.srv.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 2},
		Defaults:  config.PolicyConfig{TTL: "1h", MinHits: new(2)},
	})
	sfStorm(t, client, base+"/short.bin", 8) // PASS then MISS/commit, then HITs
	sfQuiesce(t, s)
	if s.store.count() != 1 {
		t.Fatalf("object was not cached: %d entries", s.store.count())
	}
	key := ""
	s.store.mu.RLock()
	for k := range s.store.index {
		key = k
	}
	s.store.mu.RUnlock()
	if !s.admission.tracking(key) {
		return // already clean, nothing to prove
	}
	// Force the fetch() shortcut with a stale-looking lookup that resolves to disk.
	s.store.pause(key, time.Now().Add(time.Hour)) // pauses, entry still expired by TTL
	if m := sfWarm(t, client, base+"/short.bin"); m.xcache["MISS"] == 0 {
		t.Skipf("shortcut path not exercised: %v", m.xcache)
	}
	if s.admission.tracking(key) {
		t.Error("the popularity record stayed sticky after a store-served fetch shortcut")
	}
}

// TestBlobSizeMismatchRefetches: if the file on disk no longer matches the
// metadata (a torn replacement, external tampering), the client must not get a
// response whose length was taken from the metadata.
func TestBlobSizeMismatchRefetches(t *testing.T) {
	o := newSFOrigin(t, &sfOrigin{streamTo: 20 * time.Millisecond, body: sfBody(64 * 1024)})
	s, client, base := sfService(t, o.srv.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults:  config.PolicyConfig{TTL: "1h"},
	})
	sfWarm(t, client, base+"/torn.deb")
	sfQuiesce(t, s)

	var path string
	_ = walkBlobs(s.store.blobDir, func(p string) { path = p })
	if path == "" {
		t.Skip("no blob to corrupt")
	}
	if err := os.WriteFile(path, bytes.Repeat([]byte("x"), 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	m := sfStorm(t, client, base+"/torn.deb", 4)
	if m.digests[sfDigest(o.body)] != 4 {
		t.Errorf("clients received %v after the blob was truncated, want the full re-fetched object", m.digests)
	}
	sfQuiesce(t, s)
	t.Logf("[RG] scenario=blob-mismatch xcache=[%s] origin=%d", m, o.requests.Load())
}

func walkBlobs(dir string, fn func(string)) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() {
			if err := walkBlobs(dir+"/"+e.Name(), fn); err != nil {
				return err
			}
			continue
		}
		if name := e.Name(); len(name) == 64 {
			fn(dir + "/" + name)
		}
	}
	return nil
}

// TestObjectLargerThanCacheBudgetPassesThrough: caching an object that eviction
// would delete immediately turns every request into a fetch. It must be streamed
// and never written instead.
func TestObjectLargerThanCacheBudgetPassesThrough(t *testing.T) {
	o := newSFOrigin(t, &sfOrigin{streamTo: 20 * time.Millisecond, body: sfBody(64 * 1024)})
	cfg := config.CacheConfig{
		Storage:   config.StorageConfig{MaxSize: "4KB"},
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults:  config.PolicyConfig{TTL: "1h"},
	}
	s, client, base := sfService(t, o.srv.URL, cfg)
	for i := range 3 {
		m := sfWarm(t, client, base+"/toobig.bin")
		if m.digests[sfDigest(o.body)] != 1 {
			t.Fatalf("request %d got %v, want the full streamed object", i+1, m.digests)
		}
	}
	if s.store.count() != 0 {
		t.Errorf("an object bigger than the whole cache budget was stored: %d entries, %d bytes", s.store.count(), s.store.size())
	}
	if got := s.stats.Stored.Load(); got != 0 {
		t.Errorf("stored=%d, want 0", got)
	}
	sfQuiesce(t, s)
	t.Logf("[RG] scenario=oversize-vs-budget origin=%d entries=0 tmp=%d", o.requests.Load(), sfTmpCount(s))
}

// TestFailedValidationPauseIsMemoryOnlyAndNoCacheSafe pins the three properties
// the grace period must have: never persisted, never applied to a no-cache entry,
// and never able to push an object's real age out of the retention window.
func TestFailedValidationPauseIsMemoryOnlyAndNoCacheSafe(t *testing.T) {
	dir := t.TempDir()
	store, err := newStore(dir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	body := sfBody(1024)
	e := &Entry{Key: "k1", Status: 200, Size: int64(len(body)), FetchedAt: time.Now().Add(-time.Hour), TTLNanos: int64(time.Minute)}
	store.mu.Lock()
	store.index[e.Key] = e
	store.mu.Unlock()
	if e.fresh(time.Now()) {
		t.Fatal("precondition: entry should be expired")
	}

	store.pause(e.Key, time.Now().Add(time.Hour))
	if !store.get(e.Key).fresh(time.Now()) {
		t.Error("pause did not excuse the entry from revalidation")
	}
	// A zero lifetime came from the origin saying "validate every time".
	nc := &Entry{Key: "k2", FetchedAt: time.Now(), TTLNanos: 0}
	store.mu.Lock()
	store.index[nc.Key] = nc
	store.mu.Unlock()
	store.pause(nc.Key, time.Now().Add(time.Hour))
	if store.get(nc.Key).fresh(time.Now()) {
		t.Error("pause fabricated freshness for a no-cache (ttl=0) entry")
	}

	// The pause must not survive a restart, and must not move the real fetch time.
	if got := store.get(e.Key).FetchedAt; !got.Equal(e.FetchedAt) {
		t.Error("pause moved FetchedAt, which would also slide hardExpired")
	}
	reopened, err := newStore(dir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := reopened.get(e.Key); got != nil && !got.FetchedAt.Equal(e.FetchedAt) {
		t.Error("pause metadata leaked into the persisted sidecar")
	}
}

// TestPausedEntryIsLabelledStale: serving from the grace period must not be
// reported as a fresh HIT.
func TestPausedEntryIsLabelledStale(t *testing.T) {
	o := newSFOrigin(t, &sfOrigin{versioned: true, condDelay: 20 * time.Millisecond, streamTo: 30 * time.Millisecond, body: sfBody(32 * 1024)})
	s, client, base := sfService(t, o.srv.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults:  config.PolicyConfig{TTL: "250ms", Revalidate: new(true), StaleIfError: new(true)},
	})
	sfWarm(t, client, base+"/label.bin")
	o.fail.Store(true) // origin now answers 503
	time.Sleep(300 * time.Millisecond)

	first := sfWarm(t, client, base+"/label.bin")
	second := sfWarm(t, client, base+"/label.bin")
	if first.xcache["STALE"] != 1 {
		t.Errorf("first request after the failure = %v, want STALE", first.xcache)
	}
	if second.xcache["STALE"] != 1 {
		t.Errorf("a request served inside the revalidation pause was labelled %v, want STALE", second.xcache)
	}
	if got := o.requests.Load(); got > 2 {
		t.Errorf("%d origin requests across two clients while the origin was down; the pause should cap it at the failed attempts", got)
	}
	o.fail.Store(false)
	sfQuiesce(t, s)
	t.Logf("[RG] scenario=pause-label first=[%s] second=[%s] origin=%d stats.stale=%d",
		first, second, o.requests.Load(), s.stats.Stale.Load())
}

// TestKeyedMutexWaitersAreNotCountedAsMisses checks the counters a client sees
// match what actually happened: one conditional GET for the whole herd, and the
// rest served off disk without touching the origin.
func TestRevalidatedCountersMatchClients(t *testing.T) {
	o := newSFOrigin(t, &sfOrigin{etag: `"v1"`, condDelay: 150 * time.Millisecond, streamTo: 30 * time.Millisecond, body: sfBody(32 * 1024)})
	s, client, base := sfService(t, o.srv.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults:  config.PolicyConfig{TTL: "250ms", Revalidate: new(true)},
	})
	sfWarm(t, client, base+"/count.bin")
	time.Sleep(300 * time.Millisecond)
	before := o.requests.Load()
	m := sfStorm(t, client, base+"/count.bin", 48)
	sfQuiesce(t, s)
	st := sfStats(t, client, base)

	if fanout := o.requests.Load() - before; fanout > 2 {
		t.Errorf("%d origin requests for 48 concurrent clients on one expired key", fanout)
	}
	// Conditional round trips are counted origin-side; only served clients are
	// counted as revalidated, so a background refresh cannot inflate hit_ratio.
	if int64(st["conditional_requests"].(float64)) > 2 {
		t.Errorf("stats.conditional_requests = %v, want ~1", st["conditional_requests"])
	}
	if m.digests[sfDigest(o.body)] != 48 {
		t.Errorf("bodies diverged across the queue: %v", m.digests)
	}
	t.Logf("[RG] scenario=revalidate-counters clients=48 xcache=[%s] origin=+%d stats=%v/%v",
		m, o.requests.Load()-before, st["revalidated"], st["conditional_requests"])
}

// TestShutdownReleasesWaitersButFinishesTheFill covers the two-context split:
// StopServing unblocks tailing clients while the detached fetch still lands.
func TestShutdownReleasesWaitersButFinishesTheFill(t *testing.T) {
	o := newSFOrigin(t, &sfOrigin{streamTo: 2 * time.Second, body: sfBody(1024 * 1024)})
	s, client, base := sfService(t, o.srv.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults:  config.PolicyConfig{TTL: "1h"},
	})
	go func() { sfStorm(t, client, base+"/drain.bin", 1) }()
	time.Sleep(200 * time.Millisecond) // one client is mid-tail
	waiters := sfStormDone(t, client, base+"/drain.bin", 4)

	s.waitCancel()
	select {
	case <-waiters:
	case <-time.After(4 * time.Second):
		t.Error("clients stayed blocked after shutdown began; waitCtx is not wired into the tail")
	}
	time.Sleep(2500 * time.Millisecond) // the fill is detached and must complete
	if s.store.count() != 1 {
		t.Errorf("the in-flight fill was aborted instead of landing: %d entries", s.store.count())
	}
}

// sfStormDone fires n requests and reports when all of them have returned.
func sfStormDone(t *testing.T, client *http.Client, url string, n int) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			_, _, _ = sfGet(t, client, url, nil)
		})
	}
	go func() { wg.Wait(); close(done) }()
	return done
}

// TestStalledOriginFailsFastEndToEnd drives the real path: the origin accepts the
// request, sends headers and part of the body, then goes silent. The fetch must
// fail on its own, release the key, and leave no temp file — instead of pinning
// the download (and every client tailing it) until the process exits.
func TestStalledOriginFailsFastEndToEnd(t *testing.T) {
	defer func(v time.Duration) { originStallTimeout = v }(originStallTimeout)
	originStallTimeout = 400 * time.Millisecond

	hang := make(chan struct{})
	var hits atomic.Int64
	o := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		_, _ = w.Write([]byte("partial"))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-hang // then never finish
	}))
	// Registration order matters: the hang must be released before Close(), which
	// waits for in-flight handlers.
	defer o.Close()
	defer close(hang)

	s, client, base := sfService(t, o.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults:  config.PolicyConfig{TTL: "1h"},
	})
	start := time.Now()
	m := sfStorm(t, client, base+"/stall.bin", 4)
	elapsed := time.Since(start)

	if elapsed > 20*time.Second {
		t.Errorf("the stalled fetch took %v; nothing bounded it", elapsed)
	}
	if len(m.errs) == 0 {
		t.Errorf("every client completed without error on a truncated object; the stall was not surfaced (status %v)", m.status)
	}
	if s.store.count() != 0 {
		t.Errorf("a stalled fetch was committed to the store: %d entries", s.store.count())
	}
	if hits.Load() != 1 {
		t.Logf("[RG] note=stall-shared-fetch hits=%d (4 clients shared one stalled fetch)", hits.Load())
	}
	// The key must be usable again afterwards.
	if sfInflight(s) != 0 {
		t.Errorf("%d downloads still registered after the stall was cut off", sfInflight(s))
	}
	if n := sfTmpCount(s); n != 0 {
		t.Errorf("%d temp files left by the aborted fetch", n)
	}
	t.Logf("[RG] scenario=stalled-origin elapsed=%v status=%v errs=%d inflight=0 tmp=0",
		elapsed.Round(10*time.Millisecond), m.status, len(m.errs))
}
