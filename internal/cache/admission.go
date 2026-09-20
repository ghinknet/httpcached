package cache

import (
	"container/list"
	"sync"
)

// admissionFilter implements popularity-based cache admission: an object is
// only written to disk once it has been requested min_hits times. Below that
// threshold requests are streamed straight through, so one-off ("cold")
// downloads never evict genuinely hot artefacts or waste disk.
//
// It is a bounded LRU of per-key counters; once the tracked-key budget is
// exceeded the least-recently-seen counters are dropped. This is an
// approximate frequency filter (counts can be lost on eviction), which is fine
// for separating cold from hot.
type admissionFilter struct {
	mu    sync.Mutex
	max   int
	ll    *list.List               // front = most recently seen
	items map[string]*list.Element // key -> element holding *counter
}

type counter struct {
	key      string
	count    int
	admitted bool
}

func newAdmissionFilter(maxKeys int) *admissionFilter {
	if maxKeys <= 0 {
		maxKeys = 100000
	}
	return &admissionFilter{
		max:   maxKeys,
		ll:    list.New(),
		items: make(map[string]*list.Element, maxKeys/4+1),
	}
}

// admit records one request for key and reports whether the object should now
// be cached. minHits <= 1 always admits immediately (and skips tracking, since
// there is nothing to count toward).
func (a *admissionFilter) admit(key string, minHits int) bool {
	if minHits <= 1 {
		return true
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if el, ok := a.items[key]; ok {
		a.ll.MoveToFront(el)
		c := el.Value.(*counter)
		// An admitted key stays admitted until the object actually lands. The
		// fetch it triggered may still be streaming, and a request that arrives
		// meanwhile must coalesce into it instead of restarting the count and
		// starting its own uncoalesced pass-through.
		if c.admitted {
			return true
		}
		c.count++
		c.admitted = c.count >= minHits
		return c.admitted
	}

	// First sighting within the window.
	el := a.ll.PushFront(&counter{key: key, count: 1, admitted: 1 >= minHits})
	a.items[key] = el

	// Evict least-recently-seen counters when over budget.
	for a.ll.Len() > a.max {
		back := a.ll.Back()
		if back == nil {
			break
		}
		a.ll.Remove(back)
		delete(a.items, back.Value.(*counter).key)
	}

	return 1 >= minHits
}

// tracking reports whether a popularity record exists for key. Used by tests to
// assert nothing is left sticky after the store takes over.
func (a *admissionFilter) tracking(key string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, ok := a.items[key]
	return ok
}

// forget drops the counter for key. Called once an object is admitted/cached so
// the counter table does not retain entries that are now tracked by the store.
func (a *admissionFilter) forget(key string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if el, ok := a.items[key]; ok {
		a.ll.Remove(el)
		delete(a.items, key)
	}
}
