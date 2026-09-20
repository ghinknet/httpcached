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

	// Origin-side accounting. Hits and misses describe what the *client* saw;
	// without these two counters a key that breaks through to the origin on
	// every request still reports a ~1.0 hit ratio, because REVALIDATED is
	// served from disk and therefore counted as a hit.
	OriginRequests      atomic.Int64 // every request that reached the origin
	ConditionalRequests atomic.Int64 // origin requests carrying validators
	CoalescedJoins      atomic.Int64 // requests served by an already in-flight download
	BackgroundRefreshes atomic.Int64 // SWR refreshes started off the request path
}

func (s *Stats) incOrigin(conditional bool) {
	s.OriginRequests.Add(1)
	if conditional {
		s.ConditionalRequests.Add(1)
	}
}
func (s *Stats) incCoalesced() { s.CoalescedJoins.Add(1) }
func (s *Stats) incRefresh()   { s.BackgroundRefreshes.Add(1) }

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

	OriginRequests      int64   `json:"origin_requests"`
	ConditionalRequests int64   `json:"conditional_requests"`
	CoalescedJoins      int64   `json:"coalesced_joins"`
	BackgroundRefreshes int64   `json:"background_refreshes"`
	OriginPerRequest    float64 `json:"origin_requests_per_client_request"`
}

func (s *Stats) snapshot(store *Store) snapshot {
	// hit_ratio is "share of served requests whose bytes came off disk", so a
	// revalidated hit counts as a hit. Read it together with origin_requests:
	// a high ratio plus one origin request per client request means the cache
	// is being broken through, which these counters exist to make visible.
	hits := s.Hits.Load() + s.Revalidated.Load()
	served := hits + s.Misses.Load() + s.Pass.Load()
	var ratio float64
	if served > 0 {
		ratio = float64(hits) / float64(served)
	}
	origin := s.OriginRequests.Load()
	var originPerReq float64
	if req := s.Requests.Load(); req > 0 {
		originPerReq = float64(origin) / float64(req)
	}
	return snapshot{
		Requests:            s.Requests.Load(),
		Hits:                s.Hits.Load(),
		Misses:              s.Misses.Load(),
		Pass:                s.Pass.Load(),
		Revalidated:         s.Revalidated.Load(),
		NotModified:         s.NotModified.Load(),
		Stale:               s.Stale.Load(),
		Errors:              s.Errors.Load(),
		Stored:              s.Stored.Load(),
		Evictions:           s.Evictions.Load(),
		Expired:             s.Expired.Load(),
		BytesFromCache:      s.BytesFromCache.Load(),
		BytesFromOrigin:     s.BytesFromOrigin.Load(),
		HitRatio:            ratio,
		Entries:             store.count(),
		DiskBytes:           store.size(),
		OriginRequests:      origin,
		ConditionalRequests: s.ConditionalRequests.Load(),
		CoalescedJoins:      s.CoalescedJoins.Load(),
		BackgroundRefreshes: s.BackgroundRefreshes.Load(),
		OriginPerRequest:    originPerReq,
	}
}
