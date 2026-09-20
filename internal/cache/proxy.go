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

	"httpcached/internal/infra/logger"

	"github.com/gofiber/fiber/v3"
	"github.com/valyala/fasthttp"
	"go.uber.org/zap"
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
	key := cacheKey(method, m.siteName, m.upstreamBase, decPath, nq)
	if sig := varySignature(baseHeader, pol.Vary); sig != "" {
		key = variantKey(key, sig)
	}
	r := &rctx{
		key:       key,
		method:    method,
		originURL: originURL,
		header:    baseHeader,
		pol:       pol,
		rangeHdr:  string(req.Header.Peek(fiber.HeaderRange)),
	}

	now := time.Now()
	entry := s.store.get(r.key)

	// A remembered 404: answer locally unless a real object has since landed.
	if entry == nil && r.pol.NegativeTTL > 0 && s.negative.hit(r.key) {
		s.stats.incHit()
		c.Set(cacheHeader, "NEGATIVE")
		return c.SendStatus(fiber.StatusNotFound)
	}

	// Range requests are only served from a full, fresh cache hit; otherwise we
	// pass through to the origin rather than populate the cache from a partial
	// response.
	if r.rangeHdr != "" {
		if entry != nil && entry.fresh(now) {
			return s.serveCurrent(c, r, entry, now, false)
		}
		return s.passThrough(c, method, originURL, baseHeader)
	}

	if entry != nil {
		if entry.fresh(now) {
			return s.serveCurrent(c, r, entry, now, false)
		}
		s.store.touch(r.key)
		return s.serveStale(c, r, entry, now)
	}

	// Cold miss: only cache once the object proves popular. The admission record
	// is cleared by the downloader once the object actually lands, not here.
	if !s.admission.admit(r.key, pol.MinHits) {
		return s.passThrough(c, method, originURL, baseHeader)
	}
	return s.fetch(c, r)
}

// serveStale answers a request for an entry whose freshness lifetime lapsed.
//
// With stale_while_revalidate the client is served the copy on disk at once and
// a single background refresh is started, so an expiring hot key costs one
// origin round trip total and no client waits for it. Without that budget the
// caller blocks on the per-key gate in refreshNow, which still admits only one
// origin request per expiry window.
func (s *Service) serveStale(c fiber.Ctx, r *rctx, entry *Entry, now time.Time) error {
	if r.pol.StaleWhileRevalidate > 0 && now.Before(entry.staleUntil(r.pol.StaleWhileRevalidate)) {
		s.startBackgroundRefresh(r, entry)
		s.stats.incStale()
		return s.serveBlob(c, r, entry, "STALE")
	}
	return s.refreshNow(c, r, entry)
}

// startBackgroundRefresh queues one refresh for key off the request path. If a
// refresh is already running (the gate is held) it does nothing: the caller is
// about to serve the stale copy either way.
func (s *Service) startBackgroundRefresh(r *rctx, entry *Entry) {
	unlock, free := s.validating.TryLock(r.key)
	if !free {
		return
	}
	s.stats.incRefresh()
	pol := r.pol
	// refreshEntry clones the header before adding validators, so sharing it with
	// a goroutine that outlives this request is safe and avoids copying a map per
	// stale hit.
	spec := fetchSpec{method: r.method, rawURL: r.originURL, header: r.header, pol: pol}
	key := r.key
	e := *entry
	go func() {
		defer unlock()
		res := s.refreshEntry(key, &e, spec)
		if res.outcome != refreshDead {
			return
		}
		logger.Debug("background refresh failed", zap.String("key", key), zap.Error(res.err))
		if pol.StaleIfError {
			// Same pause as the blocking path: don't let every subsequent stale
			// serve trigger another doomed round trip.
			s.store.pause(key, time.Now().Add(failedValidationGrace))
		}
	}()
}

// refreshNow is the blocking refresh: it holds the per-key gate, so concurrent
// clients for one expired key queue behind a single origin request instead of
// each issuing their own conditional GET.
func (s *Service) refreshNow(c fiber.Ctx, r *rctx, entry *Entry) error {
	spec := fetchSpec{method: r.method, rawURL: r.originURL, header: r.header, pol: r.pol}

	// A refresh is already streaming (possibly started by a background job):
	// attach to it rather than validating again.
	if d := s.downloader.join(r.key); d != nil {
		return s.serveDownload(c, r, d)
	}
	return s.validateNow(c, r, entry, spec)
}

// validateNow holds the per-key gate for exactly one refresh attempt. The unlock
// is deferred inside a helper so a panic anywhere below (recovered by fasthttp)
// cannot leave the key gated forever.
func (s *Service) validateNow(c fiber.Ctx, r *rctx, entry *Entry, spec fetchSpec) error {
	unlock := s.validating.Lock(r.key)
	type attempt struct {
		res   refreshResult
		fresh *Entry
	}
	out := &attempt{}
	func() {
		defer unlock()
		// The previous gate holder may have refreshed this exact object for us.
		if cur := s.store.get(r.key); cur != nil && cur.fresh(time.Now()) {
			out.fresh = cur
			return
		}
		out.res = s.refreshEntry(r.key, entry, spec)
	}()

	if out.fresh != nil {
		return s.serveCurrent(c, r, out.fresh, time.Now(), false)
	}
	res := out.res
	switch res.outcome {
	case refreshedMeta:
		// 304: the bytes on disk are current again. Re-read the entry — the copy
		// this request came in with still carries the pre-refresh lifetime, and
		// labelling from it would call a freshly validated object STALE.
		cur := entry
		if fresh := s.store.get(r.key); fresh != nil {
			cur = fresh
		}
		return s.serveCurrent(c, r, cur, time.Now(), true)
	case refreshedBody:
		// The new bytes are already streaming through the shared download.
		return s.fetch(c, r)
	default: // refreshDead
		if r.pol.StaleIfError {
			if ok, serr := s.tryServeBlob(c, r, entry, "STALE"); ok || serr != nil {
				s.stats.incStale()
				s.store.pause(r.key, time.Now().Add(failedValidationGrace))
				return serr
			}
		}
		s.stats.incErrors()
		if res.status >= http.StatusInternalServerError {
			// Replay the origin's own verdict instead of inventing a 502: the
			// status and Retry-After are what clients and CI runners back off on.
			copyResponseHeaders(c, res.header)
			c.Set(cacheHeader, "ERROR")
			return c.SendStatus(res.status)
		}
		return fiberError(c, fiber.StatusBadGateway, "origin error: "+res.err.Error())
	}
}

// serveCurrent streams the stored object and labels the answer by how current it
// really is: HIT inside the freshness lifetime, REVALIDATED straight after a
// validation, STALE when it is only being served because a failed revalidation
// bought a pause. It also keeps the hit counters and the eviction accounting in
// step with what the client was told.
func (s *Service) serveCurrent(c fiber.Ctx, r *rctx, entry *Entry, now time.Time, validated bool) error {
	label := "HIT"
	switch {
	case validated:
		// A completed validation makes the answer current even where the
		// lifetime itself is zero (an origin saying Cache-Control: no-cache).
		label = "REVALIDATED"
		s.stats.incRevalidated()
	case !entry.withinTTL(now):
		label = "STALE"
		s.stats.incStale()
	default:
		s.stats.incHit()
	}
	s.store.touch(r.key)
	return s.serveBlob(c, r, entry, label)
}

// failedValidationGrace is how long an entry may be served without revalidation
// after the origin failed a validation attempt. It only applies to policies with
// stale_if_error set, i.e. operators who already accepted a stale answer.
const failedValidationGrace = 5 * time.Second

// refreshOutcome says what a refresh decided about one key.
type refreshOutcome int

// refreshResult carries enough detail to answer the client faithfully: an
// origin-side failure keeps its status and headers so they can be replayed
// instead of being flattened into a 502 we invented.
type refreshResult struct {
	outcome refreshOutcome
	status  int
	header  http.Header
	err     error
}

const (
	refreshedBody refreshOutcome = iota // new content is streaming through the downloader
	refreshedMeta                       // 304: the bytes on disk are current again
	refreshDead                         // origin failed (transport error or 5xx)
)

// refreshEntry performs the actual origin round trip for one key. Callers must
// hold the per-key gate so at most one of these runs per key.
func (s *Service) refreshEntry(key string, entry *Entry, spec fetchSpec) refreshResult {
	// A full-object download may still be streaming even though the gate is free
	// again: the validation that adopted it released the gate as soon as the
	// download was registered. Attaching costs nothing and avoids asking the
	// origin a second time for bytes already on their way.
	if d := s.downloader.join(key); d != nil {
		d.release()
		return refreshResult{outcome: refreshedBody}
	}

	if !spec.pol.Revalidate || (entry.ETag == "" && entry.LastModified == "") {
		// Nothing to validate against: refetch the whole object. The download
		// outlives this reference, so concurrent fetch() calls join it.
		s.downloader.start(key, spec).release()
		return refreshResult{outcome: refreshedBody}
	}

	h := spec.header.Clone()
	if h == nil {
		h = http.Header{}
	}
	if entry.ETag != "" {
		h.Set("If-None-Match", entry.ETag)
	}
	if entry.LastModified != "" {
		h.Set("If-Modified-Since", entry.LastModified)
	}
	spec.header = h

	resp, err := s.upstream.Load().do(s.ctx, spec.method, spec.rawURL, h)
	if err != nil {
		return refreshResult{outcome: refreshDead, err: err}
	}
	switch {
	case resp.StatusCode == http.StatusNotModified:
		resp.Body.Close()
		ttl := spec.pol.TTL
		if spec.pol.RespectOrigin {
			if d, ok := originMaxAge(resp.Header); ok {
				ttl = d
			}
		}
		s.store.refresh(key, time.Now(), ttl)
		// Origin-side counter only: Revalidated is counted where a client is
		// actually told so, so a background refresh cannot inflate hit_ratio.
		s.stats.incNotModified()
		return refreshResult{outcome: refreshedMeta, status: resp.StatusCode}

	case resp.StatusCode >= http.StatusInternalServerError:
		// A reachable origin that failed is an error too: without this the caller
		// discards a perfectly usable copy on disk and returns 5xx.
		res := refreshResult{outcome: refreshDead, status: resp.StatusCode, header: resp.Header.Clone(),
			err: fmt.Errorf("origin status %d", resp.StatusCode)}
		resp.Body.Close()
		return res

	default:
		// Content changed (or an unexpected status): stream the response we
		// already hold into the shared download instead of dropping it and
		// requesting the object a second time.
		spec.resp = resp
		s.downloader.start(key, spec).release()
		return refreshResult{outcome: refreshedBody, status: resp.StatusCode}
	}
}

// fetch serves a miss (or a refetch) through the single-flight downloader: one
// origin connection, the body teed live to every concurrent requester.
func (s *Service) fetch(c fiber.Ctx, r *rctx) error {
	// The object may have landed while this request waited behind a per-key gate
	// or a slow client; check before paying for a second fetch.
	if e := s.store.get(r.key); e != nil && e.fresh(time.Now()) {
		// The store owns this key now; drop any pending popularity record so it
		// cannot stay "admitted" forever without ever settling a download.
		s.admission.forget(r.key)
		return s.serveCurrent(c, r, e, time.Now(), false)
	}
	d := s.downloader.start(r.key, fetchSpec{
		method: r.method,
		rawURL: r.originURL,
		header: r.header,
		pol:    r.pol,
	})
	return s.serveDownload(c, r, d)
}

// serveDownload streams one shared download to this client. The download
// reference transfers to the tailReader, which releases it once fasthttp
// finishes (or aborts) the body.
func (s *Service) serveDownload(c fiber.Ctx, r *rctx, d *download) error {
	select {
	case <-d.headerReady:
	case <-s.waitCtx.Done():
		d.release()
		return fiberError(c, fiber.StatusServiceUnavailable, "shutting down")
	}

	if d.headerErr != nil {
		d.release()
		if r.pol.StaleIfError {
			if e := s.store.get(r.key); e != nil {
				if ok, serr := s.tryServeBlob(c, r, e, "STALE"); ok || serr != nil {
					s.stats.incStale()
					// Pause revalidation: the next client would otherwise start
					// the same failing fetch, one after another, for as long as
					// the origin is down.
					s.store.pause(r.key, time.Now().Add(failedValidationGrace))
					return serr
				}
			}
		}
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

// serveBlob streams a cached object from disk, honouring a single byte range.
// If the blob has vanished (evicted between lookup and open) it falls back to a
// fresh fetch — or to a pass-through for a range request, which must never be
// answered with the whole object.
func (s *Service) serveBlob(c fiber.Ctx, r *rctx, entry *Entry, xcache string) error {
	if ok, err := s.tryServeBlob(c, r, entry, xcache); ok || err != nil {
		return err
	}
	s.store.dropIfSame(r.key, entry.FetchedAt)
	if r.rangeHdr != "" {
		return s.passThrough(c, r.method, r.originURL, r.header)
	}
	return s.fetch(c, r)
}

// tryServeBlob streams the stored object and reports whether it got far enough
// to own the response. ok=false means the blob file is gone and the caller
// should fetch from the origin instead.
func (s *Service) tryServeBlob(c fiber.Ctx, r *rctx, entry *Entry, xcache string) (ok bool, err error) {
	f, oerr := s.store.openBlob(r.key)
	if oerr != nil {
		return false, nil
	}
	// The file must be the object the metadata describes. A concurrent commit (or
	// corruption) that left a different length behind would truncate or overrun the
	// response, which apt/dnf report as a size mismatch — treat it as a lost blob.
	if info, serr := f.Stat(); serr != nil || info.Size() != entry.Size {
		f.Close()
		return false, nil
	}

	applyStoredHeaders(c, entry)
	c.Set(fiber.HeaderAcceptRanges, "bytes")
	c.Set(cacheHeader, xcache)
	if xcache == "STALE" {
		// RFC 9114 §4.2.4: a stale response must be labelled as such.
		c.Set("Warning", `110 "Response is Stale"`)
	}

	if r.rangeHdr != "" {
		return true, s.serveRange(c, f, entry, r.rangeHdr)
	}
	c.Status(entry.Status)
	s.stats.addCacheBytes(entry.Size)
	return true, c.SendStream(f, int(entry.Size)) // fasthttp closes f after writing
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

// varySignature extracts the header values a policy declared as variants, in
// canonical order. Because the result feeds the cache key, it also decides the
// single-flight merge: two requests whose declared headers differ never share an
// origin fetch, so a follower can never be served bytes produced for somebody
// else's credential.
func varySignature(h http.Header, names []string) string {
	if len(names) == 0 {
		return ""
	}
	var b strings.Builder
	for _, n := range names {
		b.WriteString(n)
		b.WriteByte(':')
		b.WriteString(strings.Join(h.Values(n), ","))
		b.WriteByte('\n')
	}
	return b.String()
}

// variantKey folds a vary signature into an already-computed cache key. Keys are
// only widened when a policy declares vary, so objects cached before the field
// existed keep their identity.
func variantKey(key, varySig string) string {
	if varySig == "" {
		return key
	}
	h := sha256.New()
	_, _ = io.WriteString(h, key)
	_, _ = h.Write([]byte{'\n'})
	_, _ = io.WriteString(h, varySig)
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
