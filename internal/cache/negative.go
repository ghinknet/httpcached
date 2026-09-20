package cache

import (
	"container/list"
	"sync"
	"time"
)

// negativeCache remembers that the origin answered 404/410 for a key, so a
// missing object stops being an open door to the upstream. Without it every
// request for a nonexistent path — a scanner probing a mirror, a CI job with a
// typo in a URL, a wheel that was never published — is fetched afresh, because
// only status 200 is ever committed to the store.
//
// It is opt-in per policy (defaults.negative_ttl) and only covers 404/410: other
// statuses may carry headers (Location on a 3xx) or bodies we must not invent.
// Entries are keyed by cache key and expire on their own; the table is LRU-bounded
// so a flood of random keys cannot grow it without limit.
type negativeCache struct {
	mu      sync.Mutex
	entries map[string]*list.Element // key -> element holding *negEntry
	ll      *list.List               // front = most recently seen
	max     int
}

type negEntry struct {
	key      string
	expireAt time.Time
}

func newNegativeCache(maxEntries int) *negativeCache {
	if maxEntries <= 0 {
		maxEntries = 100000
	}
	return &negativeCache{
		entries: make(map[string]*list.Element, maxEntries/4+1),
		ll:      list.New(),
		max:     maxEntries,
	}
}

// mark records "this key was not there as of now, for ttl". ttl <= 0 disables
// the whole mechanism, which is the default.
func (n *negativeCache) mark(key string, ttl time.Duration) {
	if n == nil || ttl <= 0 {
		return
	}
	now := time.Now()
	n.mu.Lock()
	defer n.mu.Unlock()

	if el, ok := n.entries[key]; ok {
		n.ll.MoveToFront(el)
		el.Value.(*negEntry).expireAt = now.Add(ttl)
		return
	}
	el := n.ll.PushFront(&negEntry{key: key, expireAt: now.Add(ttl)})
	n.entries[key] = el
	for n.ll.Len() > n.max {
		back := n.ll.Back()
		if back == nil {
			break
		}
		n.ll.Remove(back)
		delete(n.entries, back.Value.(*negEntry).key)
	}
}

// hit reports whether key is currently inside a negative window. Expired
// entries are dropped on sight so the table shrinks without a sweeper.
func (n *negativeCache) hit(key string) bool {
	if n == nil {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	el, ok := n.entries[key]
	if !ok {
		return false
	}
	e := el.Value.(*negEntry)
	if !time.Now().Before(e.expireAt) {
		n.ll.Remove(el)
		delete(n.entries, key)
		return false
	}
	return true
}

func (n *negativeCache) count() int {
	if n == nil {
		return 0
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.entries)
}
