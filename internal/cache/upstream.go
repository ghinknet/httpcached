package cache

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"httpcached/internal/infra/config"
	"httpcached/internal/infra/logger"

	"go.uber.org/zap"
)

// hopByHopHeaders are connection-scoped headers that must never be forwarded
// between the client and the origin, nor stored in the cache (RFC 7230 §6.1).
var hopByHopHeaders = map[string]struct{}{
	"connection":          {},
	"keep-alive":          {},
	"proxy-authenticate":  {},
	"proxy-authorization": {},
	"te":                  {},
	"trailer":             {},
	"trailers":            {},
	"transfer-encoding":   {},
	"upgrade":             {},
}

func isHopByHop(name string) bool {
	_, ok := hopByHopHeaders[strings.ToLower(name)]
	return ok
}

// upstreamClient is the shared origin HTTP client. A single tuned transport is
// reused across all upstreams so connection pooling and limits apply globally.
type upstreamClient struct {
	client *http.Client
	ua     string // when non-empty, overrides the UA sent to the origin
	stats  *Stats // optional origin-side accounting
}

func buildUpstreamClient(cfg config.UpstreamConfig, stats *Stats) *upstreamClient {
	maxConns := cfg.MaxConnsPerHost
	if maxConns <= 0 {
		maxConns = 256
	}
	maxIdle := cfg.MaxIdleConnsPerHost
	if maxIdle <= 0 {
		maxIdle = 64
	}

	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   parseDurationOr(cfg.DialTimeout, 10*time.Second),
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxConnsPerHost:       maxConns,
		MaxIdleConns:          maxConns * 2,
		MaxIdleConnsPerHost:   maxIdle,
		IdleConnTimeout:       parseDurationOr(cfg.IdleConnTimeout, 90*time.Second),
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: parseDurationOr(cfg.ResponseHeaderTimeout, 30*time.Second),
		// We never want transparent gzip: a shared cache must store a body it
		// can replay to any client regardless of its Accept-Encoding. Sending
		// no Accept-Encoding (see buildOriginHeader) plus this keeps bodies
		// identity-encoded with a real Content-Length.
		DisableCompression: true,
	}

	c := &http.Client{Transport: tr}
	if !cfg.FollowRedirects {
		// Return 3xx responses to the caller verbatim instead of following.
		c.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
	} else {
		// Same 10-hop cap as Go's default policy, but the error names every
		// hop so a misbehaving origin (e.g. a CDN redirect loop) is diagnosable
		// straight from the log.
		c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				chain := make([]string, 0, len(via)+1)
				for _, r := range via {
					chain = append(chain, r.URL.String())
				}
				chain = append(chain, req.URL.String())
				return fmt.Errorf("stopped after 10 redirects: %s", strings.Join(chain, " -> "))
			}
			return nil
		}
	}
	return &upstreamClient{client: c, ua: strings.TrimSpace(cfg.UserAgent), stats: stats}
}

// do issues a request to the origin. header should already be filtered
// (hop-by-hop stripped). The returned response's Body must be closed by the
// caller. Failures are logged here — the single choke point every origin
// request goes through — so err.log always carries the root cause.
func (u *upstreamClient) do(ctx context.Context, method, rawURL string, header http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, nil)
	if err != nil {
		return nil, err
	}
	if header != nil {
		req.Header = header
	}
	if u.ua != "" {
		req.Header.Set("User-Agent", u.ua)
	}
	// Single choke point for every origin interaction, so this counter cannot
	// miss a path: fetch, revalidation and pass-through all come through here.
	// A followed redirect chain counts as the one logical fetch that started it.
	if u.stats != nil {
		u.stats.incOrigin(req.Header.Get("If-None-Match") != "" || req.Header.Get("If-Modified-Since") != "")
	}
	resp, err := u.client.Do(req)
	if err != nil {
		logger.Error("origin request failed",
			zap.String("method", method),
			zap.String("url", rawURL),
			zap.Error(err),
		)
	}
	return resp, err
}

// closeIdle releases pooled connections; called when the client is replaced on
// config reload so old transports don't leak idle sockets.
func (u *upstreamClient) closeIdle() {
	if t, ok := u.client.Transport.(*http.Transport); ok {
		t.CloseIdleConnections()
	}
}

// originMaxAge derives a freshness lifetime from an origin response's
// Cache-Control / Expires headers. Used only when a policy sets respect_origin.
// no-store / no-cache map to a zero lifetime (always revalidate).
func originMaxAge(h http.Header) (time.Duration, bool) {
	if cc := h.Get("Cache-Control"); cc != "" {
		for part := range strings.SplitSeq(cc, ",") {
			part = strings.TrimSpace(strings.ToLower(part))
			if part == "no-store" || part == "no-cache" {
				return 0, true
			}
			for _, k := range []string{"s-maxage=", "max-age="} {
				if after, ok := strings.CutPrefix(part, k); ok {
					if n, err := strconv.Atoi(after); err == nil {
						if n < 0 {
							n = 0
						}
						return time.Duration(n) * time.Second, true
					}
				}
			}
		}
	}
	if exp := h.Get("Expires"); exp != "" {
		if t, err := http.ParseTime(exp); err == nil {
			d := max(time.Until(t), 0)
			return d, true
		}
	}
	return 0, false
}
