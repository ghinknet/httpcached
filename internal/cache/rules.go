package cache

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"httpcached/internal/infra/config"
)

// Policy is the fully-resolved caching behaviour for a request, produced by
// overlaying a matched rule onto the configured defaults.
type Policy struct {
	Cache         bool          // false => never cache (pure pass-through)
	TTL           time.Duration // freshness lifetime
	Immutable     bool          // never revalidate; serve until evicted
	Revalidate    bool          // when stale, do a conditional GET
	MinHits       int           // popularity threshold before caching
	RespectOrigin bool          // fold origin Cache-Control/Expires into TTL
	StaleIfError  bool          // serve stale copy when revalidation fails
	IgnoreQuery   bool          // drop the query string from the cache key
	MaxObjectSize int64         // bytes; objects larger than this aren't cached
}

// reqInfo carries the URL-derivable dimensions used for rule matching, all
// known before the origin is contacted.
type reqInfo struct {
	host     string
	path     string
	ext      string
	upstream string
}

type compiledRule struct {
	name      string
	exts      map[string]struct{}
	pathRe    *regexp.Regexp
	hosts     map[string]struct{}
	upstreams map[string]struct{}
	policy    Policy
}

// ruleSet is an immutable, compiled view of the rule list; it is swapped
// atomically on config reload.
type ruleSet struct {
	defaults Policy
	rules    []compiledRule
}

// builtinDefaults is the policy used before the operator's `defaults` block is
// applied, so a sparse config still behaves sanely.
func builtinDefaults(defaultMinHits int) Policy {
	if defaultMinHits <= 0 {
		defaultMinHits = 2
	}
	return Policy{
		Cache:         true,
		TTL:           24 * time.Hour,
		Immutable:     false,
		Revalidate:    true,
		MinHits:       defaultMinHits,
		RespectOrigin: false,
		StaleIfError:  true,
		IgnoreQuery:   false,
		MaxObjectSize: 0,
	}
}

// overlay applies the set (non-nil/non-empty) fields of pc onto base.
func overlay(base Policy, pc config.PolicyConfig) Policy {
	p := base
	if pc.Cache != nil {
		p.Cache = *pc.Cache
	}
	if pc.TTL != "" {
		p.TTL = parseDurationOr(pc.TTL, p.TTL)
	}
	if pc.Immutable != nil {
		p.Immutable = *pc.Immutable
	}
	if pc.Revalidate != nil {
		p.Revalidate = *pc.Revalidate
	}
	if pc.MinHits != nil {
		p.MinHits = *pc.MinHits
	}
	if pc.RespectOrigin != nil {
		p.RespectOrigin = *pc.RespectOrigin
	}
	if pc.StaleIfError != nil {
		p.StaleIfError = *pc.StaleIfError
	}
	if pc.IgnoreQuery != nil {
		p.IgnoreQuery = *pc.IgnoreQuery
	}
	if pc.MaxObjectSize != "" {
		p.MaxObjectSize = parseSizeOr(pc.MaxObjectSize, p.MaxObjectSize)
	}
	return p
}

func toSet(vals []string, lower bool) map[string]struct{} {
	if len(vals) == 0 {
		return nil
	}
	m := make(map[string]struct{}, len(vals))
	for _, v := range vals {
		if lower {
			v = strings.ToLower(v)
		}
		m[strings.TrimPrefix(v, ".")] = struct{}{}
	}
	return m
}

// buildRuleSet compiles the configured rules. A bad path_regex is a fatal
// configuration error (returned, not silently ignored).
func buildRuleSet(cfg config.CacheConfig) (*ruleSet, error) {
	base := overlay(builtinDefaults(cfg.Admission.DefaultMinHits), cfg.Defaults)

	rs := &ruleSet{defaults: base, rules: make([]compiledRule, 0, len(cfg.Rules))}
	for i, r := range cfg.Rules {
		cr := compiledRule{
			name:      r.Name,
			exts:      toSet(r.Match.Ext, true),
			hosts:     toSet(r.Match.Host, true),
			upstreams: toSet(r.Match.Upstream, false),
			policy:    overlay(base, r.Policy),
		}
		if r.Match.PathRegex != "" {
			re, err := regexp.Compile(r.Match.PathRegex)
			if err != nil {
				name := r.Name
				if name == "" {
					name = fmt.Sprintf("#%d", i)
				}
				return nil, fmt.Errorf("rule %s: bad path_regex %q: %w", name, r.Match.PathRegex, err)
			}
			cr.pathRe = re
		}
		rs.rules = append(rs.rules, cr)
	}
	return rs, nil
}

// match returns the policy for a request: the first rule whose every specified
// dimension matches wins, otherwise the defaults.
func (rs *ruleSet) match(info reqInfo) Policy {
	for i := range rs.rules {
		if rs.rules[i].matches(info) {
			return rs.rules[i].policy
		}
	}
	return rs.defaults
}

func (cr *compiledRule) matches(info reqInfo) bool {
	if cr.exts != nil {
		if _, ok := cr.exts[info.ext]; !ok {
			return false
		}
	}
	if cr.hosts != nil {
		if _, ok := cr.hosts[strings.ToLower(info.host)]; !ok {
			return false
		}
	}
	if cr.upstreams != nil {
		if _, ok := cr.upstreams[info.upstream]; !ok {
			return false
		}
	}
	if cr.pathRe != nil && !cr.pathRe.MatchString(info.path) {
		return false
	}
	// A rule with no matchers at all matches everything (acts as an override
	// of the defaults).
	return true
}

// extOf returns the lowercased final extension of a path (no leading dot), or
// "" if none. "foo.tar.gz" -> "gz".
func extOf(path string) string {
	slash := strings.LastIndexByte(path, '/')
	name := path
	if slash >= 0 {
		name = path[slash+1:]
	}
	dot := strings.LastIndexByte(name, '.')
	if dot < 0 || dot == len(name)-1 {
		return ""
	}
	return strings.ToLower(name[dot+1:])
}
