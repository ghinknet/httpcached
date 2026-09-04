package cache

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"go.gh.ink/json/v2"

	"httpcached/internal/infra/logger"

	"go.uber.org/zap"
)

// Store is the disk-backed blob store with an in-memory metadata index. Bodies
// live in sharded files under blobs/; metadata is a .meta JSON sidecar beside
// each blob. The index is rebuilt by scanning sidecars on startup, so the cache
// survives restarts (warm across CI runs).
type Store struct {
	blobDir string
	tmpDir  string

	mu      sync.RWMutex
	index   map[string]*Entry
	curSize int64

	maxSize int64         // soft cap; eviction runs above it (0 = unlimited)
	maxAge  time.Duration // hard retention cap (0 = none)
}

func newStore(dir string, maxSize int64, maxAge time.Duration) (*Store, error) {
	s := &Store{
		blobDir: filepath.Join(dir, "blobs"),
		tmpDir:  filepath.Join(dir, "tmp"),
		index:   make(map[string]*Entry),
		maxSize: maxSize,
		maxAge:  maxAge,
	}
	for _, d := range []string{s.blobDir, s.tmpDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}
	// A crash can leave half-written tmp blobs behind; clear them.
	cleanDir(s.tmpDir)
	s.loadIndex()
	return s, nil
}

// blobPath shards a hex key into blobs/<h0:2>/<h2:4>/<hex> to keep directories
// small. key is always a 64-char sha256 hex string.
func (s *Store) blobPath(key string) string {
	return filepath.Join(s.blobDir, key[0:2], key[2:4], key)
}

func (s *Store) metaPath(key string) string { return s.blobPath(key) + ".meta" }

// newTemp returns an open temp file under tmp/ for an in-progress download.
func (s *Store) newTemp(key string) (*os.File, error) {
	return os.CreateTemp(s.tmpDir, key+"-*")
}

// get returns the entry for key (or nil). The returned pointer is shared with
// the index; only stat fields are mutated under lock via touch.
func (s *Store) get(key string) *Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.index[key]
}

// touch bumps access accounting to bias eviction toward keeping hot objects.
func (s *Store) touch(key string) {
	now := time.Now()
	s.mu.Lock()
	if e := s.index[key]; e != nil {
		e.Hits++
		e.LastAccess = now
	}
	s.mu.Unlock()
}

// openBlob opens the body file for reading.
func (s *Store) openBlob(key string) (*os.File, error) {
	return os.Open(s.blobPath(key))
}

// commit moves a completed temp blob into place and records its metadata. The
// blob is renamed first, then the .meta sidecar is written; a crash in between
// leaves an orphan blob (no meta) that loadIndex cleans up — the inverse (meta
// without a valid blob) can never occur.
func (s *Store) commit(e *Entry, tmpBlobPath string) error {
	bp := s.blobPath(e.Key)
	if err := os.MkdirAll(filepath.Dir(bp), 0o755); err != nil {
		return err
	}
	if err := os.Rename(tmpBlobPath, bp); err != nil {
		return err
	}
	if err := writeMetaFile(s.metaPath(e.Key), e); err != nil {
		// Best effort: drop the blob so we don't keep an un-indexed body.
		_ = os.Remove(bp)
		return err
	}

	s.mu.Lock()
	if old := s.index[e.Key]; old != nil {
		s.curSize -= old.Size
	}
	s.index[e.Key] = e
	s.curSize += e.Size
	s.mu.Unlock()
	return nil
}

// refresh updates the metadata of an existing entry in place (used after a 304
// revalidation to extend freshness without rewriting the body).
func (s *Store) refresh(key string, fetchedAt time.Time, ttl time.Duration) {
	s.mu.Lock()
	e := s.index[key]
	if e != nil {
		e.FetchedAt = fetchedAt
		e.TTLNanos = int64(ttl)
	}
	s.mu.Unlock()
	if e != nil {
		_ = writeMetaFile(s.metaPath(key), e)
	}
}

// del removes an entry and its files from the cache.
func (s *Store) del(key string) {
	s.mu.Lock()
	if e := s.index[key]; e != nil {
		s.curSize -= e.Size
		delete(s.index, key)
	}
	s.mu.Unlock()
	_ = os.Remove(s.blobPath(key))
	_ = os.Remove(s.metaPath(key))
}

func (s *Store) size() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.curSize
}

func (s *Store) count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.index)
}

// sweepExpired removes entries past the hard retention cap. Returns the count
// removed.
func (s *Store) sweepExpired(now time.Time) int {
	if s.maxAge <= 0 {
		return 0
	}
	var victims []string
	s.mu.RLock()
	for k, e := range s.index {
		if e.hardExpired(now, s.maxAge) {
			victims = append(victims, k)
		}
	}
	s.mu.RUnlock()
	for _, k := range victims {
		s.del(k)
	}
	return len(victims)
}

// evictToSize evicts least-valuable entries (fewest hits, then least recently
// accessed) until the store is back under maxSize. Returns entries evicted.
func (s *Store) evictToSize() int {
	if s.maxSize <= 0 {
		return 0
	}
	s.mu.RLock()
	if s.curSize <= s.maxSize {
		s.mu.RUnlock()
		return 0
	}
	type cand struct {
		key        string
		size       int64
		hits       int64
		lastAccess time.Time
	}
	cands := make([]cand, 0, len(s.index))
	for k, e := range s.index {
		cands = append(cands, cand{k, e.Size, e.Hits, e.LastAccess})
	}
	target := s.curSize - s.maxSize
	s.mu.RUnlock()

	sort.Slice(cands, func(i, j int) bool {
		if cands[i].hits != cands[j].hits {
			return cands[i].hits < cands[j].hits
		}
		return cands[i].lastAccess.Before(cands[j].lastAccess)
	})

	var reclaimed int64
	var evicted int
	for _, c := range cands {
		if reclaimed >= target {
			break
		}
		s.del(c.key)
		reclaimed += c.size
		evicted++
	}
	return evicted
}

// loadIndex rebuilds the in-memory index from .meta sidecars and reconciles the
// blob/meta pair: a meta whose blob is missing or size-mismatched is dropped,
// and a blob with no valid meta (a crash orphan) is removed.
func (s *Store) loadIndex() {
	type pair struct {
		hasBlob  bool
		blobSize int64
		hasMeta  bool
		metaPath string
	}
	pairs := make(map[string]*pair)
	get := func(key string) *pair {
		p := pairs[key]
		if p == nil {
			p = &pair{}
			pairs[key] = p
		}
		return p
	}

	_ = filepath.WalkDir(s.blobDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		name := d.Name()
		if key, ok := metaKey(name); ok {
			p := get(key)
			p.hasMeta = true
			p.metaPath = path
		} else {
			info, e := d.Info()
			if e != nil {
				return nil
			}
			p := get(name)
			p.hasBlob = true
			p.blobSize = info.Size()
		}
		return nil
	})

	var loaded, cleaned int
	for key, p := range pairs {
		if p.hasMeta {
			e, err := readMetaFile(p.metaPath)
			if err == nil && p.hasBlob && e.Size == p.blobSize && e.Key == key {
				s.index[key] = e
				s.curSize += e.Size
				loaded++
				continue
			}
		}
		// Orphan or inconsistent: remove whatever is on disk for this key.
		_ = os.Remove(s.blobPath(key))
		_ = os.Remove(s.metaPath(key))
		cleaned++
	}

	logger.Info("cache index loaded",
		zap.Int("entries", loaded),
		zap.Int("cleaned", cleaned),
		zap.Int64("bytes", s.curSize),
	)
}

// metaKey returns the cache key for a .meta filename, or ("", false) otherwise.
func metaKey(name string) (string, bool) {
	const suffix = ".meta"
	if len(name) > len(suffix) && name[len(name)-len(suffix):] == suffix {
		return name[:len(name)-len(suffix)], true
	}
	return "", false
}

func writeMetaFile(path string, e *Entry) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err = f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

func readMetaFile(path string) (*Entry, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var e Entry
	if err = json.Unmarshal(data, &e); err != nil {
		return nil, err
	}
	if e.Key == "" {
		return nil, errors.New("meta missing key")
	}
	return &e, nil
}

func cleanDir(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		_ = os.RemoveAll(filepath.Join(dir, e.Name()))
	}
}
