package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/valyala/fasthttp"
)

const cacheHeader = "X-Cache"

// rctx bundles everything the serve helpers need about one request so they can
// fall back to a fresh fetch without re-parsing.
type rctx struct {
	key       string
	method    string
	originURL string
	header    http.Header
	pol       Policy
	rangeHdr  string
}

// handleProxy is the catch-all cache handler. It resolves the request to an
// upstream, decides a policy, and serves it from cache, by revalidation, by a
// coalesced fetch, or by a pure pass-through.
func (s *Service) handleProxy(c fiber.Ctx) error {
	s.stats.incRequests()

	req := c.Request()
	method := string(req.Header.Method())
	host := string(req.Host())
	decPath := string(req.URI().Path())
	origPath := string(req.URI().PathOriginal())
	query := string(req.URI().QueryString())

	m, ok := s.router.Load().match(host, decPath)
	if !ok {
		return fiberError(c, fiber.StatusNotFound, "no upstream configured for host "+host)
	}

	pol := s.rules.Load().match(reqInfo{
		host:     host,
		path:     decPath,
		ext:      extOf(decPath),
		upstream: m.upstreamBase,
	})

	originURL := m.originURL(origPath, query)
	baseHeader := buildOriginHeader(req)

	// Only GET participates in caching; everything else is proxied verbatim.
	if method != fiber.MethodGet {
		return s.passThrough(c, method, originURL, baseHeader)
	}
	// Policy opt-out (e.g. auth/token endpoints).
	if !pol.Cache {
		return s.passThrough(c, method, originURL, baseHeader)
	}

	nq := normalizeQuery(query, pol.IgnoreQuery)
	r := &rctx{
		key:       cacheKey(method, m.siteName, m.upstreamBase, decPath, nq),
		method:    method,
		originURL: originURL,
		header:    baseHeader,
		pol:       pol,
		rangeHdr:  string(req.Header.Peek(fiber.HeaderRange)),
	}

	now := time.Now()
	entry := s.store.get(r.key)

	// Range requests are only served from a full, fresh cache hit; otherwise we
	// pass through to the origin rather than populate the cache from a partial
	// response.
	if r.rangeHdr != "" {
		if entry != nil && entry.fresh(now) {
			s.store.touch(r.key)
			s.stats.incHit()
			return s.serveBlob(c, r, entry, "HIT")
		}
		return s.passThrough(c, method, originURL, baseHeader)
	}

	if entry != nil {
		s.store.touch(r.key)
		if entry.fresh(now) {
			s.stats.incHit()
			return s.serveBlob(c, r, entry, "HIT")
		}
		if pol.Revalidate && (entry.ETag != "" || entry.LastModified != "") {
			return s.revalidate(c, r, entry)
		}
		// Stale with no validators: refetch. Bypass admission — it is hot.
		return s.fetch(c, r)
	}

	// Cold miss: only cache once the object proves popular.
	if !s.admission.admit(r.key, pol.MinHits) {
		return s.passThrough(c, method, originURL, baseHeader)
	}
	s.admission.forget(r.key)
	return s.fetch(c, r)
}

// fetch serves a miss (or stale refetch) through the single-flight downloader:
// one origin connection, the body teed live to every concurrent requester.
func (s *Service) fetch(c fiber.Ctx, r *rctx) error {
	d := s.downloader.getOrCreate(r.key, r.method, r.originURL, r.header, r.pol)

	select {
	case <-d.headerReady:
	case <-s.ctx.Done():
		d.release()
		return fiberError(c, fiber.StatusServiceUnavailable, "shutting down")
	}

	if d.headerErr != nil {
		d.release()
		return fiberError(c, fiber.StatusBadGateway, "origin error: "+d.headerErr.Error())
	}

	s.stats.incMiss()
	applyStoredHeaders(c, d.header)
	if d.status == http.StatusOK {
		c.Set(fiber.HeaderAcceptRanges, "bytes")
	}
	c.Set(cacheHeader, "MISS")
	c.Status(d.status)

	tr := d.newTailReader()
	if d.size >= 0 {
		return c.SendStream(tr, int(d.size))
	}
	return c.SendStream(tr)
}

// revalidate handles a stale entry that carries validators: a conditional GET
// refreshes its TTL on 304, falls back to a fresh fetch on change, and (when
// allowed) serves the stale copy if the origin is unreachable.
func (s *Service) revalidate(c fiber.Ctx, r *rctx, entry *Entry) error {
	h := r.header.Clone()
	if entry.ETag != "" {
		h.Set("If-None-Match", entry.ETag)
	}
	if entry.LastModified != "" {
		h.Set("If-Modified-Since", entry.LastModified)
	}

	resp, err := s.upstream.Load().do(s.ctx, r.method, r.originURL, h)
	if err != nil {
		if r.pol.StaleIfError {
			s.stats.incStale()
			return s.serveBlob(c, r, entry, "STALE")
		}
		s.stats.incErrors()
		return fiberError(c, fiber.StatusBadGateway, "origin unreachable: "+err.Error())
	}

	if resp.StatusCode == http.StatusNotModified {
		resp.Body.Close()
		ttl := r.pol.TTL
		if r.pol.RespectOrigin {
			if d, ok := originMaxAge(resp.Header); ok {
				ttl = d
			}
		}
		s.store.refresh(r.key, time.Now(), ttl)
		s.stats.incRevalidated()
		s.stats.incNotModified()
		return s.serveBlob(c, r, entry, "REVALIDATED")
	}

	// Content changed (200) or unexpected status: re-fetch fresh through the
	// coalescing downloader.
	resp.Body.Close()
	return s.fetch(c, r)
}

// serveBlob streams a cached object from disk, honouring a single byte range.
// If the blob has vanished (evicted between lookup and open) it falls back to a
// fresh fetch.
func (s *Service) serveBlob(c fiber.Ctx, r *rctx, entry *Entry, xcache string) error {
	f, err := s.store.openBlob(r.key)
	if err != nil {
		s.store.del(r.key)
		return s.fetch(c, r)
	}

	applyStoredHeaders(c, entry)
	c.Set(fiber.HeaderAcceptRanges, "bytes")
	c.Set(cacheHeader, xcache)

	if r.rangeHdr != "" {
		return s.serveRange(c, f, entry, r.rangeHdr)
	}

	c.Status(entry.Status)
	s.stats.addCacheBytes(entry.Size)
	return c.SendStream(f, int(entry.Size)) // fasthttp closes f after writing
}

// serveRange serves a single byte range from an open blob file. Multi-range
// requests fall back to serving the first range; unsatisfiable ranges get 416.
func (s *Service) serveRange(c fiber.Ctx, f *os.File, entry *Entry, rangeHdr string) error {
	start, length, ok := parseRange(rangeHdr, entry.Size)
	if !ok {
		_ = f.Close()
		c.Set(fiber.HeaderContentRange, "bytes */"+strconv.FormatInt(entry.Size, 10))
		return c.SendStatus(fiber.StatusRequestedRangeNotSatisfiable)
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		_ = f.Close()
		return fiberError(c, fiber.StatusInternalServerError, "seek failed")
	}
	c.Set(fiber.HeaderContentRange, fmt.Sprintf("bytes %d-%d/%d", start, start+length-1, entry.Size))
	c.Status(fiber.StatusPartialContent)
	s.stats.addCacheBytes(length)
	return c.SendStream(&sectionFile{f: f, r: io.LimitReader(f, length)}, int(length))
}

// passThrough proxies a request to the origin without caching anything. Used
// for non-GET methods, no-cache policies, cold (un-admitted) objects and
// uncached range requests.
func (s *Service) passThrough(c fiber.Ctx, method, originURL string, header http.Header) error {
	resp, err := s.upstream.Load().do(s.ctx, method, originURL, header)
	if err != nil {
		s.stats.incErrors()
		return fiberError(c, fiber.StatusBadGateway, "origin error: "+err.Error())
	}

	s.stats.incPass()
	copyResponseHeaders(c, resp.Header)
	c.Set(cacheHeader, "PASS")
	c.Status(resp.StatusCode)

	if resp.ContentLength >= 0 {
		return c.SendStream(resp.Body, int(resp.ContentLength)) // fasthttp closes Body
	}
	return c.SendStream(resp.Body)
}

// --- helpers ---------------------------------------------------------------

// sectionFile adapts a seeked+limited *os.File to an io.ReadCloser so fasthttp
// can stream a byte range and still close the underlying file.
type sectionFile struct {
	f *os.File
	r io.Reader
}

func (s *sectionFile) Read(p []byte) (int, error) { return s.r.Read(p) }
func (s *sectionFile) Close() error               { return s.f.Close() }

func cacheKey(method, site, upstream, path, normQuery string) string {
	h := sha256.New()
	for _, part := range []string{method, site, upstream, path, normQuery} {
		_, _ = io.WriteString(h, part)
		_, _ = h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// normalizeQuery canonicalises the query for keying: dropped entirely when the
// policy ignores it, otherwise sorted so equivalent queries map to one key.
func normalizeQuery(query string, ignore bool) string {
	if ignore || query == "" {
		return ""
	}
	vals, err := url.ParseQuery(query)
	if err != nil {
		return query
	}
	return vals.Encode()
}

// forwardingHeaders are proxy-chain headers (added by a front nginx/CDN or the
// client itself) that must not leak to the origin. Forwarding e.g.
// X-Forwarded-Proto: http to an origin CDN makes it "correct" the scheme with
// a redirect to the same URL — an instant redirect loop, since our own fetch
// is already on the right scheme and keeps re-sending the stale header.
var forwardingHeaders = map[string]struct{}{
	"forwarded":          {},
	"x-forwarded-for":    {},
	"x-forwarded-host":   {},
	"x-forwarded-port":   {},
	"x-forwarded-proto":  {},
	"x-forwarded-scheme": {},
	"x-forwarded-server": {},
	"x-real-ip":          {},
	"via":                {},
}

// buildOriginHeader copies the client's request headers for forwarding to the
// origin, stripping hop-by-hop headers, Host (set from the URL),
// Accept-Encoding (so we always cache an identity body that is safe to replay
// to any client) and proxy-forwarding headers (see forwardingHeaders).
func buildOriginHeader(req *fasthttp.Request) http.Header {
	h := make(http.Header)
	req.Header.VisitAll(func(k, v []byte) {
		ks := string(k)
		if isHopByHop(ks) {
			return
		}
		if _, ok := forwardingHeaders[strings.ToLower(ks)]; ok {
			return
		}
		if strings.EqualFold(ks, "Host") || strings.EqualFold(ks, "Accept-Encoding") {
			return
		}
		h.Add(ks, string(v))
	})
	return h
}

// applyStoredHeaders writes the whitelisted response headers (from a cache
// entry's stored set, or freshly captured from an origin response) to the
// client response.
func applyStoredHeaders(c fiber.Ctx, h any) {
	switch hv := h.(type) {
	case map[string]string:
		for k, v := range hv {
			c.Set(k, v)
		}
	case http.Header:
		stored, _, _ := captureHeaders(hv)
		for k, v := range stored {
			c.Set(k, v)
		}
	case *Entry:
		for k, v := range hv.Header {
			c.Set(k, v)
		}
	}
}

// singleValuedResponseHeaders are response fields that must never be merged
// across origin header lines: comma-joining invalid duplicates corrupts the
// value. This matters in practice because fasthttp's Peek returns the phantom
// default "text/plain; charset=utf-8" for an unset Content-Type, so an Append
// would prefix every body-less-header pass-through response with it — breaking
// strict clients such as pip, which skips simple-index pages whose
// Content-Type is not exactly "text/html". For these fields the last value
// wins, matching typical proxy behaviour.
var singleValuedResponseHeaders = map[string]struct{}{
	"content-type":        {},
	"content-disposition": {},
	"content-language":    {},
	"content-encoding":    {},
	"content-range":       {},
	"location":            {},
	"etag":                {},
	"last-modified":       {},
	"expires":             {},
	"retry-after":         {},
	"date":                {},
	"www-authenticate":    {},
	"accept-ranges":       {},
}

// copyResponseHeaders forwards all origin headers except hop-by-hop and the
// length/encoding headers fasthttp manages itself. Used for transparent
// pass-through where we are not caching. Single-valued fields are copied with
// Set (last value wins); only list-based fields are Append-ed.
func copyResponseHeaders(c fiber.Ctx, h http.Header) {
	for k, vs := range h {
		if isHopByHop(k) || strings.EqualFold(k, "Content-Length") || strings.EqualFold(k, "Transfer-Encoding") {
			continue
		}
		if _, single := singleValuedResponseHeaders[strings.ToLower(k)]; single && len(vs) > 0 {
			c.Set(k, vs[len(vs)-1])
			continue
		}
		for _, v := range vs {
			c.Append(k, v)
		}
	}
}

// parseRange parses the first range of a Range header against a known size.
// Supports "bytes=a-b", "bytes=a-" and "bytes=-suffix".
func parseRange(rangeHdr string, size int64) (start, length int64, ok bool) {
	const p = "bytes="
	if !strings.HasPrefix(rangeHdr, p) || size <= 0 {
		return 0, 0, false
	}
	spec := strings.TrimPrefix(rangeHdr, p)
	if i := strings.IndexByte(spec, ','); i >= 0 {
		spec = spec[:i] // first range only
	}
	dash := strings.IndexByte(spec, '-')
	if dash < 0 {
		return 0, 0, false
	}
	startStr, endStr := strings.TrimSpace(spec[:dash]), strings.TrimSpace(spec[dash+1:])

	if startStr == "" {
		// Suffix range: last N bytes.
		n, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || n <= 0 {
			return 0, 0, false
		}
		if n > size {
			n = size
		}
		return size - n, n, true
	}

	start, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, 0, false
	}
	end := size - 1
	if endStr != "" {
		end, err = strconv.ParseInt(endStr, 10, 64)
		if err != nil || end < start {
			return 0, 0, false
		}
		if end >= size {
			end = size - 1
		}
	}
	return start, end - start + 1, true
}

func fiberError(c fiber.Ctx, code int, msg string) error {
	c.Set(cacheHeader, "ERROR")
	return c.Status(code).SendString(msg)
}
