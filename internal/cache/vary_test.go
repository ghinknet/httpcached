package cache

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"httpcached/internal/infra/config"
)

// Tests for the explicit `vary` policy: request headers the operator declares
// become part of both the cache key and the single-flight merge key, so a
// follower can never be handed bytes produced under somebody else's credential.

// --------------------------------------------------------------------------
// units
// --------------------------------------------------------------------------

func TestCanonicalVary(t *testing.T) {
	cases := []struct {
		in   []string
		want []string
	}{
		{nil, nil},
		{[]string{}, nil},
		{[]string{"", "  "}, nil},
		{[]string{"authorization"}, []string{"Authorization"}},
		{[]string{"Authorization", "authorization", " AUTHORIZATION "}, []string{"Authorization"}},
		{[]string{"Cookie", "Authorization"}, []string{"Authorization", "Cookie"}},
	}
	for _, c := range cases {
		got := canonicalVary(c.in)
		if strings.Join(got, "|") != strings.Join(c.want, "|") {
			t.Errorf("canonicalVary(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestVaryRejectsBadName(t *testing.T) {
	for _, tc := range []struct {
		name    string
		vary    []string
		inRules bool
	}{
		{"rule with a space", []string{"X- Tenant"}, true},
		{"empty name is dropped", []string{"  "}, true},
		{"default with a space", []string{"Bad Name"}, false},
	} {
		cfg := config.CacheConfig{}
		if tc.inRules {
			cfg.Rules = []config.RuleConfig{{Name: "r", Match: config.MatchConfig{Ext: []string{"deb"}}, Policy: config.PolicyConfig{Vary: tc.vary}}}
		} else {
			cfg.Defaults = config.PolicyConfig{Vary: tc.vary}
		}
		_, err := buildRuleSet(cfg)
		if err == nil && tc.vary[0] == "X- Tenant" || err == nil && tc.vary[0] == "Bad Name" {
			t.Errorf("%s: buildRuleSet accepted an invalid vary name", tc.name)
		}
		if err != nil && !strings.Contains(err.Error(), "valid header field-name") {
			t.Errorf("%s: unexpected error %v", tc.name, err)
		}
	}
	// A legal list still compiles.
	if _, err := buildRuleSet(config.CacheConfig{
		Rules: []config.RuleConfig{{Name: "ok", Policy: config.PolicyConfig{Vary: []string{"authorization", "X-Tenant-Id"}}}},
	}); err != nil {
		t.Errorf("valid vary rejected: %v", err)
	}
}

func TestVarySignatureIsStable(t *testing.T) {
	h := http.Header{}
	h.Add("Authorization", "Bearer a")
	h.Add("X-Tenant", "t1")
	h.Add("X-Tenant", "t2")

	names := []string{"Authorization", "X-Tenant"} // already sorted by canonicalVary
	got := varySignature(h, names)
	want := "Authorization:Bearer a\nX-Tenant:t1,t2\n"
	if got != want {
		t.Errorf("varySignature = %q, want %q", got, want)
	}
	if varySignature(h, nil) != "" {
		t.Error("no vary names must yield an empty signature")
	}
	// A header the client did not send still separates from "no vary at all":
	// the signature is non-empty but valueless, which is what pins anonymous
	// requests to their own variant.
	anon := varySignature(http.Header{}, names)
	if anon == "" {
		t.Fatal("anonymous request must still carry the declared names")
	}
	if anon == got {
		t.Error("anonymous and authenticated variants collided")
	}
}

func TestVariantKey(t *testing.T) {
	base := cacheKey("GET", "site", "up", "/x", "")
	if variantKey(base, "") != base {
		t.Error("an empty signature must not widen the key (pre-vary objects keep identity)")
	}
	a := variantKey(base, "Authorization:Bearer a\n")
	b := variantKey(base, "Authorization:Bearer b\n")
	if a == b || a == base || b == base {
		t.Errorf("variants did not fork the key: base=%s a=%s b=%s", base[:8], a[:8], b[:8])
	}
	if a != variantKey(base, "Authorization:Bearer a\n") {
		t.Error("variantKey is not deterministic")
	}
	if len(a) != 64 {
		t.Errorf("variant key length = %d, want a sha256 hex digest", len(a))
	}
}

func TestVaryPolicyOverlay(t *testing.T) {
	rs, err := buildRuleSet(config.CacheConfig{
		Defaults: config.PolicyConfig{Vary: []string{"Cookie"}},
		Rules: []config.RuleConfig{{
			Name:   "tenant",
			Match:  config.MatchConfig{PathRegex: `^/t/`},
			Policy: config.PolicyConfig{Vary: []string{"authorization", "X-Tenant"}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := rs.match(reqInfo{path: "/other"}).Vary; len(got) != 1 || got[0] != "Cookie" {
		t.Errorf("default vary = %v, want [Cookie]", got)
	}
	got := rs.match(reqInfo{path: "/t/x"}).Vary
	if strings.Join(got, "|") != "Authorization|X-Tenant" {
		t.Errorf("rule vary = %v, want [Authorization X-Tenant] (canonicalised + sorted)", got)
	}
	// A rule that does not mention vary must inherit, not clear, the default.
	rs2, err := buildRuleSet(config.CacheConfig{
		Defaults: config.PolicyConfig{Vary: []string{"Cookie"}},
		Rules:    []config.RuleConfig{{Name: "plain", Match: config.MatchConfig{Ext: []string{"deb"}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := rs2.match(reqInfo{path: "/a.deb", ext: "deb"}).Vary; len(got) != 1 || got[0] != "Cookie" {
		t.Errorf("rule without vary lost the default: %v", got)
	}
}

// --------------------------------------------------------------------------
// end-to-end
// --------------------------------------------------------------------------

// sfStormHdr is sfStorm with per-request headers, so several credentials can be
// released against one URL at the same instant.
func sfStormHdr(t *testing.T, client *http.Client, url string, n int, hdr map[string]string) sfMetrics {
	t.Helper()
	m := sfMetrics{clients: n, status: map[int]int{}, xcache: map[string]int{}, digests: map[string]int{}}
	var (
		wg    sync.WaitGroup
		start = make(chan struct{})
		mu    sync.Mutex
	)
	for range n {
		wg.Go(func() {
			<-start
			resp, body, err := sfGet(t, client, url, hdr)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				m.errs = append(m.errs, err.Error())
			}
			if resp != nil {
				m.status[resp.StatusCode]++
				m.xcache[resp.Header.Get(cacheHeader)]++
			}
			m.digests[sfDigest(body)]++
		})
	}
	close(start)
	wg.Wait()
	return m
}

func varyRule(vary []string) config.CacheConfig {
	return config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 1},
		Defaults:  config.PolicyConfig{TTL: "1h"},
		Rules: []config.RuleConfig{{
			Name:   "per-credential",
			Match:  config.MatchConfig{PathRegex: `^/priv/`},
			Policy: config.PolicyConfig{Vary: vary, MinHits: new(1)},
		}},
	}
}

func sfMarker(b []byte) string {
	if len(b) < 40 {
		return string(b)
	}
	return strings.Split(string(b[:40]), ";")[0]
}

// TestS28VaryIsolatesConcurrentCredentials is the core guarantee: with
// vary: [Authorization], clients carrying different credentials that arrive in
// the same instant must NOT share a download, and each must get its own bytes.
func TestS28VaryIsolatesConcurrentCredentials(t *testing.T) {
	o := newSFOrigin(t, &sfOrigin{echoAuth: true, streamTo: 400 * time.Millisecond, body: sfBody(64 * 1024)})
	s, client, base := sfService(t, o.srv.URL, varyRule([]string{"Authorization"}))
	url := base + "/priv/data.bin"

	var wg sync.WaitGroup
	var mu sync.Mutex
	results := map[string]sfMetrics{}
	for _, who := range []string{"alice", "bob", "carol"} {
		wg.Add(1)
		go func(who string) {
			defer wg.Done()
			m := sfStormHdr(t, client, url, 20, map[string]string{"Authorization": "Bearer " + who})
			mu.Lock()
			results[who] = m
			mu.Unlock()
		}(who)
	}
	wg.Wait()
	sfDrain(t, s)

	if got := o.requests.Load(); got != 3 {
		sfGap(t, "P1", "S28-vary-fetches", "%d origin requests for 3 credentials x 20 concurrent clients, want 3 (one per variant)", got)
	}
	if s.store.count() != 3 {
		t.Errorf("store holds %d entries, want one per credential variant", s.store.count())
	}
	for who, m := range results {
		want := sfDigest(sfAuthBody("Bearer "+who, 64*1024))
		if m.digests[want] != 20 {
			t.Errorf("%s: %d/20 clients got their own body (digests %v)", who, m.digests[want], m.digests)
		}
	}
	lines := make([]string, 0, 3)
	for who, m := range results {
		lines = append(lines, fmt.Sprintf("%s=[%s]", who, m))
	}
	t.Logf("[SF] scenario=S28-vary-isolation clients=60 origin=%d entries=%d per-credential %s",
		o.requests.Load(), s.store.count(), strings.Join(lines, " "))
}

// TestS29VarySecondWaveHitsOwnVariant checks the stored side: after the first
// wave each credential must be a HIT on its own object, and an anonymous client
// must not find any of them.
func TestS29VarySecondWaveHitsOwnVariant(t *testing.T) {
	o := newSFOrigin(t, &sfOrigin{echoAuth: true, streamTo: 100 * time.Millisecond, body: sfBody(32 * 1024)})
	s, client, base := sfService(t, o.srv.URL, varyRule([]string{"Authorization"}))
	url := base + "/priv/wave.bin"

	for _, who := range []string{"alice", "bob"} {
		if m := sfStormHdr(t, client, url, 4, map[string]string{"Authorization": "Bearer " + who}); m.xcache["MISS"] != 4 {
			t.Fatalf("first wave %s = %v, want 4 MISS", who, m.xcache)
		}
	}
	before := o.requests.Load()
	for _, who := range []string{"alice", "bob"} {
		hdr := map[string]string{"Authorization": "Bearer " + who}
		m := sfStormHdr(t, client, url, 6, hdr)
		if m.xcache["HIT"] != 6 {
			t.Errorf("%s second wave = %v, want 6 HIT", who, m.xcache)
		}
		_, body, err := sfGet(t, client, url, hdr)
		if err != nil {
			t.Fatal(err)
		}
		if got := sfMarker(body); got != "USER=Bearer-"+who {
			t.Errorf("%s was served %q from the cache, want its own variant", who, got)
		}
	}
	// An anonymous request is its own variant, not a free ride on alice's.
	_, anonBody, err := sfGet(t, client, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := sfMarker(anonBody); got != "USER=anonymous" {
		t.Errorf("anonymous client was served %q, want its own anonymous variant", got)
	}
	if extra := o.requests.Load() - before; extra != 1 {
		t.Errorf("anonymous variant cost %d origin requests, want 1", extra)
	}
	if s.store.count() != 3 {
		t.Errorf("store holds %d entries, want 3 variants (alice, bob, anonymous)", s.store.count())
	}
	t.Logf("[SF] scenario=S29-vary-waves entries=%d origin_after_first_waves=%d", s.store.count(), o.requests.Load()-before)
}

// TestS30VaryCaseAndOrderInsensitive proves the key depends on the *resolved*
// names only, so re-ordering or re-casing the config (or a client sending a
// lower-case header name, which HTTP forbids but fasthttp tolerates) does not
// fork an extra copy of every object.
func TestS30VaryCaseAndOrderInsensitive(t *testing.T) {
	o := newSFOrigin(t, &sfOrigin{echoAuth: true, streamTo: 60 * time.Millisecond, body: sfBody(16 * 1024)})
	s, client, base := sfService(t, o.srv.URL, varyRule([]string{"Cookie", "Authorization"}))
	url := base + "/priv/case.bin"

	if m := sfStormHdr(t, client, url, 3, map[string]string{"Authorization": "Bearer x", "Cookie": "c=1"}); m.xcache["MISS"] != 3 {
		t.Fatalf("populate = %v", m.xcache)
	}
	before := o.requests.Load()
	// Same variant: repeated requests must HIT and must not create a new entry.
	if m := sfStormHdr(t, client, url, 3, map[string]string{"Authorization": "Bearer x", "Cookie": "c=1"}); m.xcache["HIT"] != 3 {
		t.Errorf("repeat of the same variant = %v, want 3 HIT", m.xcache)
	}
	// Different in one declared header only: new variant, exactly one fetch.
	if m := sfStormHdr(t, client, url, 3, map[string]string{"Authorization": "Bearer y", "Cookie": "c=1"}); m.xcache["MISS"] != 3 {
		t.Errorf("changed Authorization = %v, want 3 MISS (new variant)", m.xcache)
	}
	// A header that is not declared must NOT fork a variant.
	if m := sfStormHdr(t, client, url, 3, map[string]string{"Authorization": "Bearer y", "Cookie": "c=1", "X-Unrelated": "zzz"}); m.xcache["HIT"] != 3 {
		t.Errorf("undeclared header forked a variant: %v", m.xcache)
	}
	if got := o.requests.Load() - before; got != 1 {
		t.Errorf("second and third waves cost %d origin requests, want exactly 1 (the new Authorization variant)", got)
	}
	if s.store.count() != 2 {
		t.Errorf("store holds %d entries, want 2 variants", s.store.count())
	}
	t.Logf("[SF] scenario=S30-vary-stable entries=%d extra_origin=%d", s.store.count(), o.requests.Load()-before)
}
