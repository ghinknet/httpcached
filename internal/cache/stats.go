package cache

import "sync/atomic"

// Stats holds lock-free counters for the cache. A snapshot is exposed via
// GET /_cache/stats and the X-Cache response header makes per-request outcomes
// visible to clients (handy for debugging CI cache behaviour).
type Stats struct {
	Requests        atomic.Int64
	Hits            atomic.Int64
	Misses          atomic.Int64
	Pass            atomic.Int64
	Revalidated     atomic.Int64
	NotModified     atomic.Int64
	Stale           atomic.Int64
	Errors          atomic.Int64
	Stored          atomic.Int64
	Evictions       atomic.Int64
	Expired         atomic.Int64
	BytesFromCache  atomic.Int64
	BytesFromOrigin atomic.Int64
}

func (s *Stats) incRequests()           { s.Requests.Add(1) }
func (s *Stats) incHit()                { s.Hits.Add(1) }
func (s *Stats) incMiss()               { s.Misses.Add(1) }
func (s *Stats) incPass()               { s.Pass.Add(1) }
func (s *Stats) incRevalidated()        { s.Revalidated.Add(1) }
func (s *Stats) incNotModified()        { s.NotModified.Add(1) }
func (s *Stats) incStale()              { s.Stale.Add(1) }
func (s *Stats) incErrors()             { s.Errors.Add(1) }
func (s *Stats) incStored()             { s.Stored.Add(1) }
func (s *Stats) addEvictions(n int64)   { s.Evictions.Add(n) }
func (s *Stats) addExpired(n int64)     { s.Expired.Add(n) }
func (s *Stats) addCacheBytes(n int64)  { s.BytesFromCache.Add(n) }
func (s *Stats) addOriginBytes(n int64) { s.BytesFromOrigin.Add(n) }

// snapshot is the JSON shape returned by /_cache/stats.
type snapshot struct {
	Requests        int64   `json:"requests"`
	Hits            int64   `json:"hits"`
	Misses          int64   `json:"misses"`
	Pass            int64   `json:"pass"`
	Revalidated     int64   `json:"revalidated"`
	NotModified     int64   `json:"not_modified"`
	Stale           int64   `json:"stale"`
	Errors          int64   `json:"errors"`
	Stored          int64   `json:"stored"`
	Evictions       int64   `json:"evictions"`
	Expired         int64   `json:"expired"`
	BytesFromCache  int64   `json:"bytes_from_cache"`
	BytesFromOrigin int64   `json:"bytes_from_origin"`
	HitRatio        float64 `json:"hit_ratio"`
	Entries         int     `json:"entries"`
	DiskBytes       int64   `json:"disk_bytes"`
}

func (s *Stats) snapshot(store *Store) snapshot {
	hits := s.Hits.Load() + s.Revalidated.Load()
	served := hits + s.Misses.Load() + s.Pass.Load()
	var ratio float64
	if served > 0 {
		ratio = float64(hits) / float64(served)
	}
	return snapshot{
		Requests:        s.Requests.Load(),
		Hits:            s.Hits.Load(),
		Misses:          s.Misses.Load(),
		Pass:            s.Pass.Load(),
		Revalidated:     s.Revalidated.Load(),
		NotModified:     s.NotModified.Load(),
		Stale:           s.Stale.Load(),
		Errors:          s.Errors.Load(),
		Stored:          s.Stored.Load(),
		Evictions:       s.Evictions.Load(),
		Expired:         s.Expired.Load(),
		BytesFromCache:  s.BytesFromCache.Load(),
		BytesFromOrigin: s.BytesFromOrigin.Load(),
		HitRatio:        ratio,
		Entries:         store.count(),
		DiskBytes:       store.size(),
	}
}
