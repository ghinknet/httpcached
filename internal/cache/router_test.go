package cache

import (
	"testing"

	"httpcached/internal/infra/config"
)

func testRouter(t *testing.T) *router {
	t.Helper()
	r, err := buildRouter(config.CacheConfig{
		Sites: []config.SiteConfig{
			{
				Hosts: []string{"mirror.local", "127.0.0.1"},
				Routes: []config.RouteConfig{
					{Path: "/ubuntu", Upstream: "http://archive.ubuntu.com/ubuntu"},
					{Path: "/ubuntu-ports", Upstream: "http://ports.ubuntu.com/ubuntu-ports"},
					{Path: "/npm", Upstream: "https://registry.npmjs.org"},
				},
			},
			{
				Hosts:  []string{"npm.local"},
				Routes: []config.RouteConfig{{Path: "/", Upstream: "https://registry.npmjs.org"}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRouterLongestPrefix(t *testing.T) {
	r := testRouter(t)

	// /ubuntu-ports must win over /ubuntu (longest prefix).
	m, ok := r.match("mirror.local", "/ubuntu-ports/pool/x.deb")
	if !ok || m.upstreamBase != "http://ports.ubuntu.com/ubuntu-ports" {
		t.Fatalf("ubuntu-ports match wrong: %+v ok=%v", m, ok)
	}

	m, ok = r.match("mirror.local", "/ubuntu/pool/x.deb")
	if !ok || m.upstreamBase != "http://archive.ubuntu.com/ubuntu" {
		t.Fatalf("ubuntu match wrong: %+v ok=%v", m, ok)
	}
	if got := m.originURL("/ubuntu/pool/x.deb", ""); got != "http://archive.ubuntu.com/ubuntu/pool/x.deb" {
		t.Errorf("originURL = %q", got)
	}
	if got := m.originURL("/ubuntu/p.deb", "a=1&b=2"); got != "http://archive.ubuntu.com/ubuntu/p.deb?a=1&b=2" {
		t.Errorf("originURL with query = %q", got)
	}
}

func TestRouterBoundary(t *testing.T) {
	r := testRouter(t)
	// "/ubuntufoo" must NOT match the "/ubuntu" prefix.
	if _, ok := r.match("mirror.local", "/ubuntufoo/x"); ok {
		t.Error("/ubuntufoo should not match /ubuntu")
	}
	// Exact prefix match is allowed.
	if _, ok := r.match("mirror.local", "/ubuntu"); !ok {
		t.Error("/ubuntu exact should match")
	}
}

func TestRouterHostPortAndCatchAll(t *testing.T) {
	r := testRouter(t)
	// Host with a port still selects the site.
	if _, ok := r.match("mirror.local:8000", "/npm/lodash"); !ok {
		t.Error("host:port should match")
	}
	// "/" catch-all route maps the whole namespace.
	m, ok := r.match("npm.local", "/lodash/-/lodash-4.17.21.tgz")
	if !ok {
		t.Fatal("catch-all should match")
	}
	if got := m.originURL("/lodash/-/lodash-4.17.21.tgz", ""); got != "https://registry.npmjs.org/lodash/-/lodash-4.17.21.tgz" {
		t.Errorf("catch-all originURL = %q", got)
	}
}

func TestRouterUnknownHost(t *testing.T) {
	r := testRouter(t)
	if _, ok := r.match("unknown.example", "/x"); ok {
		t.Error("unknown host should not match")
	}
}

func TestParseRange(t *testing.T) {
	size := int64(1000)
	cases := []struct {
		hdr         string
		start, leng int64
		ok          bool
	}{
		{"bytes=0-99", 0, 100, true},
		{"bytes=100-", 100, 900, true},
		{"bytes=-100", 900, 100, true},
		{"bytes=0-", 0, 1000, true},
		{"bytes=999-2000", 999, 1, true}, // clamped to size
		{"bytes=1000-1001", 0, 0, false}, // start past EOF
		{"bytes=abc", 0, 0, false},
		{"nonsense", 0, 0, false},
	}
	for _, c := range cases {
		start, leng, ok := parseRange(c.hdr, size)
		if ok != c.ok || (ok && (start != c.start || leng != c.leng)) {
			t.Errorf("parseRange(%q) = (%d,%d,%v), want (%d,%d,%v)", c.hdr, start, leng, ok, c.start, c.leng, c.ok)
		}
	}
}
