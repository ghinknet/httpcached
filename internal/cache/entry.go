package cache

import (
	"net/http"
	"time"
)

// storedHeaderWhitelist is the set of response headers persisted with an entry
// and replayed to clients. Hop-by-hop headers, Set-Cookie and connection
// management headers are deliberately excluded so a cached object is safe to
// hand to any client.
var storedHeaderWhitelist = []string{
	"Content-Type",
	"Content-Encoding",
	"Content-Disposition",
	"Content-Language",
	"ETag",
	"Last-Modified",
	"Cache-Control",
	"Expires",
	"Vary",
	"Accept-Ranges",
}

// Entry is the metadata for one cached object. It is persisted as a JSON .meta
// sidecar next to the blob and held in the in-memory index. The body itself
// lives in the blob file; only metadata is kept in memory.
type Entry struct {
	Key          string            `json:"key"`
	Status       int               `json:"status"`
	Header       map[string]string `json:"header"`
	Size         int64             `json:"size"`
	ETag         string            `json:"etag,omitempty"`
	LastModified string            `json:"last_modified,omitempty"`
	FetchedAt    time.Time         `json:"fetched_at"`
	// TTLNanos is the freshness lifetime in nanoseconds. Stored as a plain
	// int64 rather than time.Duration so the .meta file survives encoding/
	// json/v2, which has no default representation for time.Duration.
	TTLNanos  int64  `json:"ttl_ns"`
	Immutable bool   `json:"immutable,omitempty"`

	// Access accounting; mutated under the store index lock and persisted
	// best-effort (a stale Hits/LastAccess only nudges eviction ordering).
	Hits       int64     `json:"hits"`
	LastAccess time.Time `json:"last_access"`
}

// fresh reports whether the entry may be served without revalidation at now.
// Immutable entries are always fresh until they are evicted.
func (e *Entry) fresh(now time.Time) bool {
	if e.Immutable {
		return true
	}
	return now.Before(e.FetchedAt.Add(time.Duration(e.TTLNanos)))
}

// hardExpired reports whether the entry has outlived the absolute retention cap
// and should be removed regardless of freshness/immutability.
func (e *Entry) hardExpired(now time.Time, maxAge time.Duration) bool {
	if maxAge <= 0 {
		return false
	}
	return now.After(e.FetchedAt.Add(maxAge))
}

// captureHeaders extracts the whitelisted subset of an origin response's
// headers for storage. Returns the map plus the ETag and Last-Modified values
// (also surfaced as dedicated fields to drive conditional revalidation).
func captureHeaders(h http.Header) (stored map[string]string, etag, lastMod string) {
	stored = make(map[string]string, len(storedHeaderWhitelist))
	for _, k := range storedHeaderWhitelist {
		if v := h.Get(k); v != "" {
			stored[k] = v
		}
	}
	return stored, h.Get("ETag"), h.Get("Last-Modified")
}
