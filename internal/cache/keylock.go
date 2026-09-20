package cache

import "sync"

// keyedMutex serialises work per cache key while leaving different keys fully
// concurrent. It exists because the downloader only gates full-body fetches:
// revalidation and background refresh need the same "one caller per key"
// guarantee, otherwise every concurrent client issues its own conditional GET
// and a single expired hot key breaks straight through to the origin.
//
// Locks are reference-counted so the map does not grow with the number of
// distinct keys ever seen.
type keyedMutex struct {
	mu    sync.Mutex
	items map[string]*keyedLock
}

type keyedLock struct {
	key  string
	m    sync.Mutex
	refs int
}

func newKeyedMutex() *keyedMutex {
	return &keyedMutex{items: make(map[string]*keyedLock)}
}

// Lock takes the mutex for key, waiting for the current holder if any, and
// returns its release function.
func (k *keyedMutex) Lock(key string) func() {
	l := k.retain(key)
	l.m.Lock()
	return k.releaser(l)
}

// TryLock takes the mutex for key only if nobody else holds it. This is how the
// stale-while-revalidate path asks "is someone already refreshing this key?"
// without blocking the request that just got a stale answer.
func (k *keyedMutex) TryLock(key string) (func(), bool) {
	l := k.retain(key)
	if !l.m.TryLock() {
		k.drop(l)
		return nil, false
	}
	return k.releaser(l), true
}

func (k *keyedMutex) retain(key string) *keyedLock {
	k.mu.Lock()
	defer k.mu.Unlock()
	l := k.items[key]
	if l == nil {
		l = &keyedLock{key: key}
		k.items[key] = l
	}
	l.refs++
	return l
}

func (k *keyedMutex) drop(l *keyedLock) {
	k.mu.Lock()
	defer k.mu.Unlock()
	l.refs--
	if l.refs == 0 {
		delete(k.items, l.key)
	}
}

// held reports how many distinct keys currently have a gate allocated. Used by
// tests to assert that nothing leaks per-key state.
func (k *keyedMutex) held() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.items)
}

func (k *keyedMutex) releaser(l *keyedLock) func() {
	return func() {
		l.m.Unlock()
		k.drop(l)
	}
}
