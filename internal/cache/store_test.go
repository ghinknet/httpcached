package cache

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// commitTestBlob writes body to a temp file and commits it under key.
func commitTestBlob(t *testing.T, s *Store, key string, body []byte, e *Entry) {
	t.Helper()
	tf, err := s.newTemp(key)
	if err != nil {
		t.Fatalf("newTemp: %v", err)
	}
	if _, err := tf.Write(body); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = tf.Close()
	e.Key = key
	e.Size = int64(len(body))
	if e.FetchedAt.IsZero() {
		e.FetchedAt = time.Now()
	}
	if err := s.commit(e, tf.Name()); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func TestStoreCommitGet(t *testing.T) {
	dir := t.TempDir()
	s, err := newStore(dir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	key := cacheKey("GET", "site", "up", "/a/b.deb", "")
	body := []byte("hello world payload")
	commitTestBlob(t, s, key, body, &Entry{Status: 200, TTLNanos: int64(time.Hour)})

	got := s.get(key)
	if got == nil {
		t.Fatal("entry not found after commit")
	}
	if got.Size != int64(len(body)) {
		t.Errorf("size = %d, want %d", got.Size, len(body))
	}
	if s.count() != 1 || s.size() != int64(len(body)) {
		t.Errorf("count=%d size=%d", s.count(), s.size())
	}

	// Blob is readable with the right content.
	f, err := s.openBlob(key)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	buf := make([]byte, len(body))
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if string(buf) != string(body) {
		t.Errorf("blob content = %q", buf)
	}
}

func TestStorePersistence(t *testing.T) {
	dir := t.TempDir()
	s, err := newStore(dir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	key := cacheKey("GET", "site", "up", "/persist.deb", "")
	commitTestBlob(t, s, key, []byte("persist me"), &Entry{Status: 200, TTLNanos: int64(time.Hour)})

	// A fresh store over the same dir must rebuild the index from sidecars.
	s2, err := newStore(dir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if s2.get(key) == nil {
		t.Fatal("entry not recovered after restart")
	}
	if s2.count() != 1 {
		t.Errorf("recovered count = %d, want 1", s2.count())
	}
}

func TestStoreOrphanCleanup(t *testing.T) {
	dir := t.TempDir()
	s, err := newStore(dir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}

	// Orphan blob with no .meta (simulates a crash after blob rename).
	key := cacheKey("GET", "site", "up", "/orphan", "")
	bp := s.blobPath(key)
	if err := os.MkdirAll(filepath.Dir(bp), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bp, []byte("orphan"), 0o644); err != nil {
		t.Fatal(err)
	}

	// .meta with no blob (must also be cleaned).
	key2 := cacheKey("GET", "site", "up", "/metaonly", "")
	if err := writeMetaFile(s.metaPath(key2), &Entry{Key: key2, Size: 5}); err != nil {
		t.Fatal(err)
	}

	s2, err := newStore(dir, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if s2.count() != 0 {
		t.Errorf("orphans not cleaned, count = %d", s2.count())
	}
	if _, err := os.Stat(bp); !os.IsNotExist(err) {
		t.Error("orphan blob still present")
	}
	if _, err := os.Stat(s.metaPath(key2)); !os.IsNotExist(err) {
		t.Error("meta-only file still present")
	}
}

func TestStoreEviction(t *testing.T) {
	dir := t.TempDir()
	// Cap at 30 bytes; three 20-byte objects can't all fit.
	s, err := newStore(dir, 30, 0)
	if err != nil {
		t.Fatal(err)
	}
	body := make([]byte, 20)

	hot := cacheKey("GET", "s", "u", "/hot", "")
	cold1 := cacheKey("GET", "s", "u", "/cold1", "")
	cold2 := cacheKey("GET", "s", "u", "/cold2", "")

	commitTestBlob(t, s, cold1, body, &Entry{Status: 200, TTLNanos: int64(time.Hour)})
	commitTestBlob(t, s, hot, body, &Entry{Status: 200, TTLNanos: int64(time.Hour)})
	commitTestBlob(t, s, cold2, body, &Entry{Status: 200, TTLNanos: int64(time.Hour)})

	// Make "hot" clearly the most-used so eviction keeps it.
	for i := 0; i < 5; i++ {
		s.touch(hot)
	}

	evicted := s.evictToSize()
	if evicted == 0 {
		t.Fatal("expected some eviction")
	}
	if s.size() > 30 {
		t.Errorf("size after eviction = %d, want <= 30", s.size())
	}
	if s.get(hot) == nil {
		t.Error("hot (most-hit) entry should have survived eviction")
	}
}

func TestStoreSweepExpired(t *testing.T) {
	dir := t.TempDir()
	s, err := newStore(dir, 0, time.Hour) // hard cap 1h
	if err != nil {
		t.Fatal(err)
	}
	key := cacheKey("GET", "s", "u", "/old", "")
	commitTestBlob(t, s, key, []byte("old data"), &Entry{
		Status:    200,
		TTLNanos:  int64(time.Minute),
		FetchedAt: time.Now().Add(-2 * time.Hour), // older than maxAge
	})
	if n := s.sweepExpired(time.Now()); n != 1 {
		t.Errorf("sweepExpired removed %d, want 1", n)
	}
	if s.get(key) != nil {
		t.Error("hard-expired entry should be gone")
	}
}
