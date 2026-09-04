package cache

import (
	"context"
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
	ctx   context.Context        // cancelled on shutdown to unblock all waiters
	stats *Stats

	mu       sync.Mutex
	inflight map[string]*download
}

func newDownloader(store *Store, up func() *upstreamClient, ctx context.Context, stats *Stats) *downloader {
	return &downloader{store: store, up: up, ctx: ctx, stats: stats, inflight: make(map[string]*download)}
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

// getOrCreate attaches the caller to an in-flight download for key, or starts
// one. The returned download always carries a reference for the caller that
// must be released exactly once (tailReader.Close, or release() on a bail-out).
func (dl *downloader) getOrCreate(key, method, rawURL string, header http.Header, pol Policy) *download {
	dl.mu.Lock()
	if d := dl.inflight[key]; d != nil {
		d.refs++
		dl.mu.Unlock()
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
	dl.mu.Unlock()

	go dl.run(d, method, rawURL, header, pol)
	return d
}

func (dl *downloader) run(d *download, method, rawURL string, header http.Header, pol Policy) {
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

	resp, err := dl.up().do(dl.ctx, method, rawURL, header)
	if err != nil {
		_ = d.wf.Close()
		dl.stats.incErrors()
		d.failHeader(err)
		dl.maybeRetire(d)
		return
	}
	defer resp.Body.Close()

	size := resp.ContentLength
	cacheable := pol.Cache && resp.StatusCode == http.StatusOK &&
		(pol.MaxObjectSize <= 0 || size < 0 || size <= pol.MaxObjectSize)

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
			if cacheable && pol.MaxObjectSize > 0 && written > pol.MaxObjectSize {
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
	d.header = h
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
	dl.maybeRetireLocked(d)
	dl.mu.Unlock()
}

func (d *download) markCommitted() {
	d.dl.mu.Lock()
	d.committed = true
	d.dl.mu.Unlock()
}

func (dl *downloader) maybeRetire(d *download) {
	dl.mu.Lock()
	dl.maybeRetireLocked(d)
	dl.mu.Unlock()
}

// maybeRetireLocked tears the download down once it is finished and no follower
// is still streaming it: it leaves inflight, the read fd is closed, and an
// un-committed temp file is removed. Called from both release() (last follower
// leaves) and run() (fetch finished with no followers waiting).
func (dl *downloader) maybeRetireLocked(d *download) {
	if d.retired || d.refs > 0 {
		return
	}
	d.mu.Lock()
	done := d.done
	d.mu.Unlock()
	if !done {
		return
	}
	d.retired = true
	delete(dl.inflight, d.key)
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
			n := int64(len(p))
			if avail-t.off < n {
				n = avail - t.off
			}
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
