package config

type StaticConfig struct {
	Server struct {
		Host string `mapstructure:"host"`
		Port int    `mapstructure:"port"`
		// BodyLimit is the maximum accepted request body size in bytes.
		// Requests larger than this are rejected with 413 Content Too Large.
		// Leave 0/unset to fall back to the framework default (4 MiB).
		BodyLimit int `mapstructure:"body_limit"`
	} `mapstructure:"server"`
	Log struct {
		File struct {
			All string `mapstructure:"all"`
			Err string `mapstructure:"err"`
		} `mapstructure:"file"`
		MaxSize    int  `mapstructure:"max_size"`
		MaxBackups int  `mapstructure:"max_backups"`
		MaxAge     int  `mapstructure:"max_age"`
		Compress   bool `mapstructure:"compress"`
	} `mapstructure:"log"`
	Cache CacheConfig `mapstructure:"cache"`
}

// CacheConfig is the root of the reverse-proxy cache configuration. Durations
// ("5m") and sizes ("50GB") are kept as raw strings here and parsed in the
// cache package so this model stays free of custom unmarshalling; invalid or
// empty values fall back to sane built-in defaults at parse time.
type CacheConfig struct {
	Storage   StorageConfig  `mapstructure:"storage"`
	Upstream  UpstreamConfig `mapstructure:"upstream"`
	Admission Admission      `mapstructure:"admission"`
	// Defaults is the fall-back policy applied when no rule matches; rule
	// policies inherit unset fields from it.
	Defaults PolicyConfig `mapstructure:"defaults"`
	// Rules are evaluated top-to-bottom; the first whose match block matches
	// the request wins.
	Rules []RuleConfig `mapstructure:"rules"`
	// Sites maps virtual hosts to per-directory upstream routes.
	Sites []SiteConfig `mapstructure:"sites"`
}

// StorageConfig controls the on-disk blob store.
type StorageConfig struct {
	Dir               string `mapstructure:"dir"`                // root dir for blobs/ and tmp/
	MaxSize           string `mapstructure:"max_size"`           // e.g. "50GB"; 0/empty = unlimited
	MaxAge            string `mapstructure:"max_age"`            // hard retention cap, e.g. "720h"
	CaretakerInterval string `mapstructure:"caretaker_interval"` // e.g. "5m"
}

// UpstreamConfig tunes the shared origin HTTP client / connection pool.
type UpstreamConfig struct {
	MaxConnsPerHost       int    `mapstructure:"max_conns_per_host"`
	MaxIdleConnsPerHost   int    `mapstructure:"max_idle_conns_per_host"`
	IdleConnTimeout       string `mapstructure:"idle_conn_timeout"`
	DialTimeout           string `mapstructure:"dial_timeout"`
	ResponseHeaderTimeout string `mapstructure:"response_header_timeout"`
	// FollowRedirects: when false, 3xx responses are returned to the client
	// verbatim instead of being followed toward the final resource.
	FollowRedirects bool `mapstructure:"follow_redirects"`
	// UserAgent: when set, replaces the client's User-Agent on every request
	// sent to the origin. Empty = forward the client's own UA unchanged.
	UserAgent string `mapstructure:"user_agent"`
}

// Admission tunes the popularity filter that keeps cold objects off disk.
type Admission struct {
	WindowSize     int `mapstructure:"window_size"`      // max tracked keys
	DefaultMinHits int `mapstructure:"default_min_hits"` // requests before caching
}

// PolicyConfig is a partial cache policy. Pointer fields distinguish "unset"
// (inherit from Defaults) from an explicit value, so a rule can override just
// one knob. Durations/sizes are raw strings parsed by the cache package.
type PolicyConfig struct {
	Cache         *bool  `mapstructure:"cache"`
	TTL           string `mapstructure:"ttl"`
	Immutable     *bool  `mapstructure:"immutable"`
	Revalidate    *bool  `mapstructure:"revalidate"`
	MinHits       *int   `mapstructure:"min_hits"`
	RespectOrigin *bool  `mapstructure:"respect_origin"`
	StaleIfError  *bool  `mapstructure:"stale_if_error"`
	IgnoreQuery   *bool  `mapstructure:"ignore_query"`
	// MaxObjectSize: post-response guard. Objects whose body exceeds this are
	// streamed through without being cached (e.g. "2GB"). Empty = no limit.
	MaxObjectSize string `mapstructure:"max_object_size"`
	// StaleWhileRevalidate: how long past the TTL a copy may still be served
	// (labelled STALE, with a Warning header) while one background refresh
	// runs, e.g. "60s". Empty/0 = staleness blocks the request path.
	StaleWhileRevalidate string `mapstructure:"stale_while_revalidate"`
	// Vary: request header names that take part in the cache key, e.g.
	// ["Authorization"]. Unset means one object per URL is shared by every
	// client — correct for package mirrors, wrong for per-user endpoints, which
	// should be cache:false instead. Names are matched case-insensitively;
	// Accept-Encoding/Host have no effect (bodies are stored identity-encoded).
	Vary []string `mapstructure:"vary"`
	// NegativeTTL: how long a 404/410 from the origin is remembered, e.g. "30s".
	// Empty/0 disables it, so every request for a missing object goes upstream.
	NegativeTTL string `mapstructure:"negative_ttl"`
}

// RuleConfig is one entry of the first-match-wins rule list.
type RuleConfig struct {
	Name   string       `mapstructure:"name"`
	Match  MatchConfig  `mapstructure:"match"`
	Policy PolicyConfig `mapstructure:"policy"`
}

// MatchConfig selects requests by dimensions derivable from the URL alone, so
// a policy can be decided before the origin is contacted.
type MatchConfig struct {
	Ext       []string `mapstructure:"ext"`        // file extensions, no dot: ["deb","rpm"]
	PathRegex string   `mapstructure:"path_regex"` // RE2 against the request path
	Host      []string `mapstructure:"host"`       // request Host values
	Upstream  []string `mapstructure:"upstream"`   // matched upstream base URLs
}

// SiteConfig is a virtual host with directory-level upstream routes.
type SiteConfig struct {
	Hosts  []string      `mapstructure:"hosts"`
	Routes []RouteConfig `mapstructure:"routes"`
}

// RouteConfig maps a path prefix to an upstream base URL within a site.
type RouteConfig struct {
	Path     string `mapstructure:"path"`
	Upstream string `mapstructure:"upstream"`
}
