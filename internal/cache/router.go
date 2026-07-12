package cache

import (
	"fmt"
	"net/url"
	"sort"
	"strings"

	"httpcached/internal/infra/config"
)

// route maps a path prefix to an upstream base URL within a site.
type route struct {
	prefix       string // normalised, leading "/", no trailing "/" (except "/")
	upstreamBase string // normalised, no trailing "/"
}

// site is one virtual host (or set of hosts) with directory-level routes.
type site struct {
	name   string // canonical name (first host) for cache keying + logs
	routes []route
}

// router resolves a request (Host + path) to an upstream. It is immutable once
// built and swapped atomically on config reload.
type router struct {
	byHost map[string]*site // lowercased host (no port) -> site
}

// routeMatch is the result of resolving a request against the router.
type routeMatch struct {
	siteName     string
	prefix       string
	upstreamBase string
}

func normalizePrefix(p string) string {
	if p == "" {
		return "/"
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	if p != "/" {
		p = strings.TrimRight(p, "/")
	}
	return p
}

// buildRouter compiles the configured sites. Upstream URLs are validated up
// front so a typo surfaces at load/reload rather than on the first request.
func buildRouter(cfg config.CacheConfig) (*router, error) {
	r := &router{byHost: make(map[string]*site)}

	for si, sc := range cfg.Sites {
		if len(sc.Hosts) == 0 {
			return nil, fmt.Errorf("site #%d: no hosts", si)
		}
		s := &site{name: strings.ToLower(sc.Hosts[0])}
		for ri, rc := range sc.Routes {
			u, err := url.Parse(rc.Upstream)
			if err != nil || u.Scheme == "" || u.Host == "" {
				return nil, fmt.Errorf("site %s route #%d: invalid upstream %q", s.name, ri, rc.Upstream)
			}
			s.routes = append(s.routes, route{
				prefix:       normalizePrefix(rc.Path),
				upstreamBase: strings.TrimRight(rc.Upstream, "/"),
			})
		}
		// Longest-prefix match: order routes by descending prefix length.
		sort.SliceStable(s.routes, func(i, j int) bool {
			return len(s.routes[i].prefix) > len(s.routes[j].prefix)
		})
		for _, h := range sc.Hosts {
			r.byHost[strings.ToLower(h)] = s
		}
	}
	return r, nil
}

// match resolves host+path to a route. host may include a port. Returns false
// when no site/route matches.
func (r *router) match(host, path string) (routeMatch, bool) {
	host = strings.ToLower(host)
	if i := strings.LastIndexByte(host, ':'); i >= 0 {
		// Strip port, but not for bracketed IPv6 without a port.
		if !strings.HasSuffix(host, "]") {
			host = host[:i]
		}
	}
	s := r.byHost[host]
	if s == nil {
		return routeMatch{}, false
	}
	for _, rt := range s.routes {
		if prefixMatches(path, rt.prefix) {
			return routeMatch{siteName: s.name, prefix: rt.prefix, upstreamBase: rt.upstreamBase}, true
		}
	}
	return routeMatch{}, false
}

// prefixMatches reports whether path falls under prefix at a path boundary, so
// "/ubuntu" matches "/ubuntu" and "/ubuntu/x" but not "/ubuntufoo".
func prefixMatches(path, prefix string) bool {
	if prefix == "/" {
		return true
	}
	if !strings.HasPrefix(path, prefix) {
		return false
	}
	return len(path) == len(prefix) || path[len(prefix)] == '/'
}

// originURL builds the upstream URL for a matched route. The matched prefix is
// stripped from origPath (the original, still-encoded request path) and joined
// onto the upstream base; query is appended verbatim when non-empty.
func (m routeMatch) originURL(origPath, query string) string {
	rem := origPath
	if len(rem) >= len(m.prefix) {
		rem = rem[len(m.prefix):]
	}
	if rem == "" || rem[0] != '/' {
		rem = "/" + rem
	}
	out := m.upstreamBase + rem
	if query != "" {
		out += "?" + query
	}
	return out
}
