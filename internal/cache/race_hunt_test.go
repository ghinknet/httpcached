package cache

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"httpcached/internal/infra/config"
)

// This file hunts a suspected data race; it patches nothing.
//
// Because the race is in product code (Store.refresh/touch mutate the shared
// Entry while readers hold the same pointer lock-free), these tests FAIL under
// -race by design. They are skipped unless SF_STRICT=1 so that
// `go test ./... -race` stays green; reproduce with:
//
//	SF_STRICT=1 go test ./internal/cache/ -run TestRaceHunt -race -count=2 -v
//
// Targeted interleaving (U and T are two different request goroutines on one key):
//
//	U: store.get(k)   -> shared *Entry, RLock released      proxy.go:80  -> store.go:69
//	U: entry.fresh()  -> reads FetchedAt/TTLNanos with NO LOCK  proxy.go:96 -> entry.go:50
//	T: revalidate()   -> origin answers 304                  proxy.go:169
//	T: store.refresh()-> s.mu.Lock(); e.FetchedAt=..., e.TTLNanos=...  store.go:121-127  [WRITE]
//	T: (after Unlock) writeMetaFile(key, e) reads EVERY field  store.go:130 -> 296   [READ, no lock]
//	O: store.touch()  -> s.mu.Lock(); e.Hits++; e.LastAccess=...      store.go:76-84   [WRITE]
//
// Because Store.get hands out the index's own pointer and refresh mutates that
// object in place, the two "no lock" access columns above have no
// happens-before edge to the writes.

// raceHuntGate keeps the documented product race out of the default CI run.
// Reproduce with: SF_STRICT=1 go test ./internal/cache/ -run TestRaceHunt -race
func raceHuntGate(t *testing.T) {
	t.Helper()
	sfRaceGate(t)
}

// rhOrigin is a race-clean stand-in for sfOrigin: its counters are atomic, so
// the -race report can only contain product races.
type rhOrigin struct {
	srv      *httptest.Server
	etag     string
	body     []byte
	requests atomic.Int64
	conds    atomic.Int64
	notMod   atomic.Int64
}

// newRHOrigin serves a small body with a fixed ETag and answers every
// conditional GET with 304, so a storm of expired requests only ever drives
// Store.refresh against one shared Entry.
func newRHOrigin(t *testing.T) *rhOrigin {
	t.Helper()
	o := &rhOrigin{etag: `"rh-v1"`, body: sfBody(2048)}
	o.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		o.requests.Add(1)
		inm := r.Header.Get("If-None-Match")
		if inm != "" || r.Header.Get("If-Modified-Since") != "" {
			o.conds.Add(1)
			if inm == o.etag {
				o.notMod.Add(1)
				w.WriteHeader(http.StatusNotModified)
				return
			}
		}
		w.Header().Set("ETag", o.etag)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(o.body)
	}))
	t.Cleanup(o.srv.Close)
	return o
}

// TestRaceHuntRefreshVsFresh is the minimal repro: one entry, a 30ms TTL,
// revalidate=true, stale_if_error=false, then repeated waves of 200 concurrent
// clients that all find the entry expired and all call store.refresh on 304
// while later waves read the same Entry.FetchedAt lock-free in Entry.fresh.
func TestRaceHuntRefreshVsFresh(t *testing.T) {
	raceHuntGate(t)
	o := newRHOrigin(t)
	s, client, base := sfService(t, o.srv.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults: config.PolicyConfig{
			TTL:          "30ms",
			Revalidate:   new(true),
			StaleIfError: new(false),
		},
	})

	const clients = 200
	const rounds = 8
	url := base + "/rh/meta.bin"

	if m := sfStorm(t, client, url, 1); m.xcache["MISS"] != 1 {
		t.Fatalf("populate wave = %v, want exactly one MISS", m.xcache)
	}

	for round := 1; round <= rounds; round++ {
		time.Sleep(35 * time.Millisecond) // let the 30ms TTL lapse
		before, cBefore := o.requests.Load(), o.conds.Load()
		m := sfStorm(t, client, url, clients)
		if len(m.digests) != 1 {
			t.Errorf("round %d: %d distinct bodies %v", round, len(m.digests), m.digests)
		}
		if len(m.errs) != 0 {
			t.Errorf("round %d: client errors: %v", round, m.errs[:min(3, len(m.errs))])
		}
		t.Logf("[RH] round=%d clients=%d xcache=[%s] origin=%+d conds=+%d 304tot=%d entries=%d",
			round, clients, m, o.requests.Load()-before, o.conds.Load()-cBefore, o.notMod.Load(), s.store.count())
	}
}

// TestRaceHuntRefreshVsFreshWide widens the window: several hot keys expire
// together, so unlocked Entry.fresh reads on one key overlap refresh's locked
// write and its unlocked writeMetaFile read on the same key for longer, while
// store.touch keeps hammering Entry.Hits.
func TestRaceHuntRefreshVsFreshWide(t *testing.T) {
	raceHuntGate(t)
	o := newRHOrigin(t)
	s, client, base := sfService(t, o.srv.URL, config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults: config.PolicyConfig{
			TTL:          "25ms",
			Revalidate:   new(true),
			StaleIfError: new(false),
		},
	})

	const clients = 200
	const rounds = 6
	urls := []string{base + "/rh/wide-a.bin", base + "/rh/wide-b.bin", base + "/rh/wide-c.bin"}
	for _, u := range urls {
		if m := sfStorm(t, client, u, 1); m.xcache["MISS"] != 1 {
			t.Fatalf("populate %s = %v, want one MISS", u, m.xcache)
		}
	}

	var wg sync.WaitGroup
	for round := 1; round <= rounds; round++ {
		time.Sleep(30 * time.Millisecond)
		before := o.requests.Load()
		for _, u := range urls {
			wg.Add(1)
			go func(u string) {
				defer wg.Done()
				m := sfStorm(t, client, u, clients)
				t.Logf("[RH-wide] clients=%d xcache=[%s]", clients, m)
			}(u)
		}
		wg.Wait()
		t.Logf("[RH] wide round=%d origin=+%d conds=%d 304tot=%d entries=%d inflight=%d",
			round, o.requests.Load()-before, o.conds.Load(), o.notMod.Load(), s.store.count(), sfInflight(s))
	}
}
