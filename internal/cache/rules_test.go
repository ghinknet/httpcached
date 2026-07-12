package cache

import (
	"testing"
	"time"

	"httpcached/internal/infra/config"
)

func boolp(b bool) *bool { return &b }
func intp(i int) *int    { return &i }

func testRuleConfig() config.CacheConfig {
	return config.CacheConfig{
		Admission: config.Admission{DefaultMinHits: 2},
		Defaults: config.PolicyConfig{
			TTL: "24h",
		},
		Rules: []config.RuleConfig{
			{
				Name:   "immutable",
				Match:  config.MatchConfig{Ext: []string{"deb", "rpm", "tgz"}},
				Policy: config.PolicyConfig{Immutable: boolp(true), TTL: "720h", MinHits: intp(1)},
			},
			{
				Name:   "metadata",
				Match:  config.MatchConfig{PathRegex: `(InRelease|Packages(\.\w+)?)$`},
				Policy: config.PolicyConfig{TTL: "5m", Revalidate: boolp(true), MinHits: intp(1)},
			},
			{
				Name:   "nocache",
				Match:  config.MatchConfig{PathRegex: `/v2/auth`},
				Policy: config.PolicyConfig{Cache: boolp(false)},
			},
		},
	}
}

func TestRuleMatching(t *testing.T) {
	rs, err := buildRuleSet(testRuleConfig())
	if err != nil {
		t.Fatal(err)
	}

	// Immutable artefact: matched by extension.
	p := rs.match(reqInfo{path: "/pool/main/foo_1.0_amd64.deb", ext: "deb"})
	if !p.Immutable || p.MinHits != 1 || p.TTL != 720*time.Hour {
		t.Errorf("deb policy wrong: %+v", p)
	}
	if !p.Cache {
		t.Error("deb should be cacheable (inherited from defaults)")
	}

	// Metadata: matched by path regex, short TTL, must revalidate.
	p = rs.match(reqInfo{path: "/dists/stable/InRelease", ext: ""})
	if p.TTL != 5*time.Minute || !p.Revalidate || p.MinHits != 1 {
		t.Errorf("metadata policy wrong: %+v", p)
	}

	// No-cache endpoint.
	p = rs.match(reqInfo{path: "/v2/auth/token", ext: ""})
	if p.Cache {
		t.Error("auth endpoint should not be cacheable")
	}

	// Default fall-through inherits the 24h TTL and default min_hits.
	p = rs.match(reqInfo{path: "/random/file.bin", ext: "bin"})
	if p.TTL != 24*time.Hour || p.MinHits != 2 || !p.Cache {
		t.Errorf("default policy wrong: %+v", p)
	}
}

func TestBuildRuleSetBadRegex(t *testing.T) {
	cfg := config.CacheConfig{
		Rules: []config.RuleConfig{
			{Name: "bad", Match: config.MatchConfig{PathRegex: "("}},
		},
	}
	if _, err := buildRuleSet(cfg); err == nil {
		t.Error("expected error for invalid regex")
	}
}

func TestExtOf(t *testing.T) {
	cases := map[string]string{
		"/a/b/foo.deb":     "deb",
		"/x/foo.tar.gz":    "gz",
		"/no/ext":          "",
		"/trailing.":       "",
		"/UPPER.DEB":       "deb",
		"/dists/InRelease": "",
	}
	for in, want := range cases {
		if got := extOf(in); got != want {
			t.Errorf("extOf(%q) = %q, want %q", in, got, want)
		}
	}
}
