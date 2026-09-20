package cache

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"sync"
	"time"

	"httpcached/internal/infra/logger"

	"go.uber.org/zap"
)

// downloader coalesces concurrent requests for the same uncached object into a
// single origin fetch. One detached goroutine streams the
// origin body to a temp file; every requester (the one that triggered the
// fetch included) is a follower that tails that file live via a tailReader.
// Because the fetch is not tied to any client, a client disconnecting mid-
// download never aborts the fill — the cache still lands and other followers
// keep streaming.
type downloader struct {
	store *Store
	up    func() *upstreamClient // current origin client (re-read for hot-reload)
	ctx   context.Context        // cancelled when the process exits, to abort fills
	wait  context.Context        // cancelled at the start of shutdown, to release tailers
	stats *Stats

	// onSettled releases a key back to the admission filter once its download is
	// over, whether or not it landed on disk. Clearing the popularity record any
	// earlier (i.e. when admit returns true) makes the next request restart the
	// count from 1 and pass through uncoalesced while this fetch is still running;
	// never clearing it would leave keys that cannot be cached (404, oversized)
	// stuck on the fetch path instead of the pass-through one.
	onSettled func(key string)
	// onNotFound remembers a 404/410 so repeat requests stop reaching the origin.
	onNotFound func(key string, ttl time.Duration)

	mu       sync.Mutex
	inflight map[string]*download
}

func newDownloader(store *Store, up func() *upstreamClient, ctx, wait context.Context, stats *Stats) *downloader {
	return &downloader{store: store, up: up, ctx: ctx, wait: wait, stats: stats, inflight: make(map[string]*download)}
}

// download is one in-flight origin fetch and its growing temp file.
type download struct {
	dl   *downloader
	key  string
	path string   // temp file path (renamed into the blob store on commit)
	wf   *os.File // write fd, owned by run()
	rf   *os.File // read fd, shared by all tailReaders, closed at retirement

	// Response metadata, valid once headerReady is closed.
	headerReady chan struct{}
	headerOnce  sync.Once
	status      int
	header      http.Header
	size        int64 // origin Content-Length, or -1 if unknown
	headerErr   error // set iff the origin failed before any header was read

	mu      sync.Mutex
	waitCh  chan struct{} // closed+replaced on each progress/finish to wake tailers
	written int64
	done    bool
	err     error

	// Lifecycle, guarded by downloader.mu.
	refs      int
	retired   bool
	committed bool
}

// fetchSpec describes one origin fetch. Either method/rawURL/header are set and
// the download issues the request itself, or resp carries an origin response the
// caller already opened (the 200 of a revalidation) and run() takes ownership of
// it.
type fetchSpec struct {
	method string
	rawURL string
	header http.Header
	pol    Policy
	resp   *http.Response
}

// join takes a reference on a still-running download for key, or returns nil if
// there is none (nothing in flight, or the one in the map has already finished).
// Callers that must not issue an origin request while another is in flight use
// this to attach instead of racing it.
func (dl *downloader) join(key string) *download {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	d := dl.inflight[key]
	if d == nil || d.isDone() {
		return nil
	}
	d.refs++
	dl.stats.incCoalesced()
	return d
}

// start joins a still-running download for key, or begins one. The returned
// download always carries a reference for the caller that must be released
// exactly once (tailReader.Close, or release() on a bail-out).
//
// A download that has already finished is never reused, even while it lingers
// in the map: it may still hold references from slow followers, and its bytes
// may be superseded by now. Since callers only get here when the store has no
// fresh entry, joining a finished download would hand out exactly the stale
// content the caller came to replace.
func (dl *downloader) start(key string, spec fetchSpec) *download {
	var steal *http.Response
	dl.mu.Lock()
	defer func() {
		dl.mu.Unlock()
		if steal != nil && steal.Body != nil {
			_ = steal.Body.Close()
		}
	}()

	if d := dl.inflight[key]; d != nil && !d.isDone() {
		d.refs++
		dl.stats.incCoalesced()
		// The download already in flight wins: it is fetching fresh bytes. Its
		// body is closed outside this lock (see start below) — a global mutex
		// must never be held across a socket close.
		steal = spec.resp
		return d
	}
	d := &download{
		dl:          dl,
		key:         key,
		headerReady: make(chan struct{}),
		waitCh:      make(chan struct{}),
		size:        -1,
		refs:        1,
	}
	dl.inflight[key] = d
	go dl.run(d, spec)
	return d
}

// originStallTimeout bounds how long an accepted origin response may take to
// deliver the next bytes; originFetchTimeout bounds a whole fetch. Neither the
// transport's response-header timeout (which stops covering the request once a
// header arrives) nor a client's own activity covers a server that sends a header
// and then stalls, and without a limit such a download stays in inflight forever:
// every later request for that key then tails a half-written object, so the cache
// is neither correct nor free.
// Declared as vars so tests can shrink the windows without waiting a minute.
var (
	originStallTimeout = 60 * time.Second
	originFetchTimeout = 15 * time.Minute
)

// deadlineReader bounds how long an accepted origin response may stay silent.
// The transport's response-header timeout stops applying once headers have
// arrived, and the fetch context only fires at the overall deadline, so without
// this a server that trickles bytes (or nothing) would hold the download — and
// every client tailing it — open for the whole fetch budget.
type deadlineReader struct {
	ctx     context.Context
	r       io.ReadCloser
	stall   time.Duration
	onStall func() // cancels the fetch so the outstanding read can unwind
	buf     []byte
}

var errOriginStalled = errors.New("origin stopped delivering the response body")

func (d *deadlineReader) Read(p []byte) (int, error) {
	if err := d.ctx.Err(); err != nil {
		return 0, err
	}
	if len(d.buf) < len(p) {
		d.buf = make([]byte, len(p))
	}
	b := d.buf[:len(p)]

	// The inner read cannot be interrupted, so run it aside and race it against
	// the idle and fetch deadlines. Results land in our own buffer: if the
	// straggler finishes after we gave up, it writes memory nobody hands out.
	type rr struct {
		n   int
		err error
	}
	done := make(chan rr, 1)
	go func() {
		n, err := d.r.Read(b)
		done <- rr{n, err}
	}()

	t := time.NewTimer(d.stall)
	defer t.Stop()
	select {
	case v := <-done:
		if v.n > 0 {
			copy(p, b[:v.n])
		}
		return v.n, v.err
	case <-t.C:
		d.abort()
		return 0, errOriginStalled
	case <-d.ctx.Done():
		d.abort()
		return 0, d.ctx.Err()
	}
}

func (d *deadlineReader) abort() {
	if d.onStall != nil {
		d.onStall()
	}
}

func (d *deadlineReader) Close() error { return d.r.Close() }

func (dl *downloader) run(d *download, spec fetchSpec) {
	method, rawURL, pol := spec.method, spec.rawURL, spec.pol
	if dl.onSettled != nil {
		defer dl.onSettled(d.key)
	}
	fetchCtx, cancel := context.WithTimeout(dl.ctx, originFetchTimeout)
	defer cancel()

	// An adopted response is ours from here: it has to be closed even if the
	// temp file below cannot be created, or the origin connection is held
	// forever. Registered first so it also covers the reassignment of resp.Body.
	if spec.resp != nil {
		defer spec.resp.Body.Close()
	}

	tmp, err := dl.store.newTemp(d.key)
	if err != nil {
		dl.stats.incErrors()
		d.failHeader(err)
		dl.maybeRetire(d)
		return
	}
	d.path = tmp.Name()
	d.wf = tmp
	rf, err := os.Open(d.path)
	if err != nil {
		_ = d.wf.Close()
		_ = os.Remove(d.path)
		dl.stats.incErrors()
		d.failHeader(err)
		dl.maybeRetire(d)
		return
	}
	d.rf = rf

	resp := spec.resp
	if resp == nil {
		resp, err = dl.up().do(fetchCtx, method, rawURL, spec.header)
		if err != nil {
			_ = d.wf.Close()
			dl.stats.incErrors()
			d.failHeader(err)
			dl.maybeRetire(d)
			return
		}
		defer resp.Body.Close()
	}
	// Bound how long the origin may stay silent mid-body, and fail the fetch when
	// its deadline passes: the header timeout no longer covers the body, and
	// without this a stalled server pins the download — and everyone tailing it —
	// until the process exits. Reassigning Body is safe because whichever close
	// was deferred above reads the field when it runs.
	resp.Body = &deadlineReader{ctx: fetchCtx, r: resp.Body, stall: originStallTimeout, onStall: cancel}

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
		if dl.onNotFound != nil {
			dl.onNotFound(d.key, pol.NegativeTTL)
		}
	}

	size := resp.ContentLength
	limit := pol.MaxObjectSize
	if budget := dl.store.sizeBudget(); budget > 0 && (limit <= 0 || budget < limit) {
		// An object that cannot fit the whole cache would be evicted the moment it
		// lands: stream it, and let the next request pass through instead of
		// re-fetching it forever.
		limit = budget
	}
	cacheable := pol.Cache && resp.StatusCode == http.StatusOK &&
		(limit <= 0 || size < 0 || size <= limit)

	d.setHeader(resp.StatusCode, resp.Header, size)

	buf := make([]byte, 256*1024)
	var written int64
	var copyErr error
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := d.wf.Write(buf[:n]); werr != nil {
				copyErr = werr
				break
			}
			written += int64(n)
			d.addWritten(int64(n))
			if cacheable && limit > 0 && written > limit {
				cacheable = false // object grew past the cap; serve but don't store
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			copyErr = rerr
			break
		}
	}
	_ = d.wf.Sync()
	_ = d.wf.Close()
	dl.stats.addOriginBytes(written)

	if copyErr == nil && cacheable {
		entry := buildEntry(d.key, resp.StatusCode, resp.Header, written, pol)
		if cerr := dl.store.commit(entry, d.path); cerr == nil {
			d.markCommitted()
			dl.stats.incStored()
		} else {
			copyErr = cerr
		}
	}
	if copyErr != nil {
		dl.stats.incErrors()
		logger.Error("origin download failed mid-stream",
			zap.String("url", rawURL),
			zap.Int64("written", written),
			zap.Error(copyErr),
		)
	}

	d.finish(copyErr)
	dl.maybeRetire(d)
}

// --- progress / completion signalling -------------------------------------

// isDone reports whether the origin copy has finished. Lock order is
// downloader.mu then download.mu, never the reverse.
func (d *download) isDone() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.done
}

func (d *download) addWritten(n int64) {
	d.mu.Lock()
	d.written += n
	ch := d.waitCh
	d.waitCh = make(chan struct{})
	d.mu.Unlock()
	close(ch)
}

func (d *download) finish(err error) {
	d.mu.Lock()
	d.done = true
	d.err = err
	ch := d.waitCh
	d.waitCh = make(chan struct{})
	d.mu.Unlock()
	close(ch)
}

func (d *download) setHeader(status int, h http.Header, size int64) {
	d.status = status
	// Own the map: the origin's header object belongs to a response whose body
	// other goroutines are concurrently draining, and every follower reads these
	// fields after headerReady.
	d.header = h.Clone()
	d.size = size
	d.headerOnce.Do(func() { close(d.headerReady) })
}

func (d *download) failHeader(err error) {
	// Publish headerErr before closing headerReady so a waiter that wakes on
	// the channel observes it without a data race (the close is the happens-
	// before edge).
	d.headerErr = err
	d.headerOnce.Do(func() { close(d.headerReady) })
	d.finish(err)
}

// waitForMore blocks until more bytes are available past off, the download
// finishes, or the cache is shutting down.
func (d *download) waitForMore(off int64) (avail int64, done bool, err error) {
	for {
		d.mu.Lock()
		if off < d.written || d.done {
			avail, done, err = d.written, d.done, d.err
			d.mu.Unlock()
			return
		}
		ch := d.waitCh
		d.mu.Unlock()
		select {
		case <-ch:
		case <-d.dl.wait.Done():
			// Shutdown started: stop feeding this client, but leave the fill
			// itself (and every other follower's reference) alone.
			d.mu.Lock()
			avail, err = d.written, d.dl.wait.Err()
			d.mu.Unlock()
			return avail, true, err
		case <-d.dl.ctx.Done():
			d.mu.Lock()
			avail, err = d.written, d.dl.ctx.Err()
			d.mu.Unlock()
			return avail, true, err
		}
	}
}

// --- reference counting / retirement (guarded by downloader.mu) ------------

func (d *download) release() {
	dl := d.dl
	dl.mu.Lock()
	d.refs--
	tear := dl.maybeRetireLocked(d)
	dl.mu.Unlock()
	if tear != nil {
		tear.teardown()
	}
}

func (d *download) markCommitted() {
	d.dl.mu.Lock()
	d.committed = true
	d.dl.mu.Unlock()
}

func (dl *downloader) maybeRetire(d *download) {
	dl.mu.Lock()
	tear := dl.maybeRetireLocked(d)
	dl.mu.Unlock()
	if tear != nil {
		tear.teardown()
	}
}

// maybeRetireLocked tears the download down once it is finished and no follower
// is still streaming it: it leaves inflight, the read fd is closed, and an
// un-committed temp file is removed. Called from both release() (last follower
// leaves) and run() (fetch finished with no followers waiting).
func (dl *downloader) maybeRetireLocked(d *download) *download {
	if d.retired || d.refs > 0 {
		return nil
	}
	d.mu.Lock()
	done := d.done
	d.mu.Unlock()
	if !done {
		return nil
	}
	d.retired = true
	// A finished download can already have been superseded in the map by a newer
	// one for the same key; never drop that one's registration.
	if dl.inflight[d.key] == d {
		delete(dl.inflight, d.key)
	}
	return d
}

// teardown releases the descriptors of a retired download. Callers must not hold
// dl.mu here: closing an fd and unlinking a file on a wedged or NFS-backed disk
// would otherwise freeze every other in-flight download.
func (d *download) teardown() {
	if d.rf != nil {
		_ = d.rf.Close()
	}
	if !d.committed && d.path != "" {
		_ = os.Remove(d.path)
	}
}

// tailReader streams a download's body to one client, blocking for more data as
// the file grows. It implements io.ReadCloser; fasthttp reliably calls Close
// after writing the body (even on write errors), which releases the follower's
// reference — keeping the design leak-free.
type tailReader struct {
	d    *download
	off  int64
	once sync.Once
}

func (d *download) newTailReader() *tailReader { return &tailReader{d: d} }

func (t *tailReader) Read(p []byte) (int, error) {
	for {
		avail, done, derr := t.d.waitForMore(t.off)
		if t.off < avail {
			n := min(avail-t.off, int64(len(p)))
			rn, rerr := t.d.rf.ReadAt(p[:n], t.off)
			t.off += int64(rn)
			if rerr != nil && rerr != io.EOF {
				return rn, rerr
			}
			return rn, nil
		}
		if done {
			if derr != nil {
				return 0, derr
			}
			return 0, io.EOF
		}
	}
}

func (t *tailReader) Close() error {
	t.once.Do(func() { t.d.release() })
	return nil
}

// buildEntry assembles the metadata to persist for a freshly-fetched object.
func buildEntry(key string, status int, h http.Header, size int64, pol Policy) *Entry {
	stored, etag, lastMod := captureHeaders(h)
	ttl := pol.TTL
	if pol.RespectOrigin {
		if d, ok := originMaxAge(h); ok {
			ttl = d
		}
	}
	now := time.Now()
	return &Entry{
		Key:          key,
		Status:       status,
		Header:       stored,
		Size:         size,
		ETag:         etag,
		LastModified: lastMod,
		FetchedAt:    now,
		TTLNanos:     int64(ttl),
		Immutable:    pol.Immutable,
		Hits:         1,
		LastAccess:   now,
	}
}
