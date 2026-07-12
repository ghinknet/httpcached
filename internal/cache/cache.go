package cache

import (
	"context"
	"sync/atomic"
	"time"

	"httpcached/internal/infra/config"
	"httpcached/internal/infra/logger"

	"github.com/gofiber/fiber/v3"
	"go.uber.org/zap"
)

// Service is the assembled cache: a disk store, the popularity filter, the
// single-flight downloader and a background caretaker, plus hot-swappable views
// of the routing table, rule set and origin client.
type Service struct {
	ctx    context.Context
	cancel context.CancelFunc

	store     *Store
	stats     *Stats
	admission *admissionFilter

	// Swapped atomically on SIGHUP config reload; the cache contents persist.
	router   atomic.Pointer[router]
	rules    atomic.Pointer[ruleSet]
	upstream atomic.Pointer[upstreamClient]

	downloader *downloader
	caretaker  *caretaker
}

// svc is the process-wide cache instance, mirroring the scaffold's
// package-singleton style (config.Get(), logger.L).
var svc *Service

// Init builds the cache service from config. It must run after config.Init and
// logger.Init. A configuration error (bad upstream URL, bad regex, unwritable
// cache dir) is returned so the caller can abort startup.
func Init() error {
	cfg := config.Get().Cache

	dir := cfg.Storage.Dir
	if dir == "" {
		dir = "./cache_data"
	}
	store, err := newStore(dir, parseSizeOr(cfg.Storage.MaxSize, 0), parseDurationOr(cfg.Storage.MaxAge, 0))
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{
		ctx:       ctx,
		cancel:    cancel,
		store:     store,
		stats:     &Stats{},
		admission: newAdmissionFilter(cfg.Admission.WindowSize),
	}
	if err := s.rebuild(cfg); err != nil {
		cancel()
		return err
	}

	s.downloader = newDownloader(store, func() *upstreamClient { return s.upstream.Load() }, ctx, s.stats)
	s.caretaker = newCaretaker(store, s.stats, parseDurationOr(cfg.Storage.CaretakerInterval, 5*time.Minute))
	s.caretaker.start()

	svc = s

	config.OnReload(func() {
		if err := svc.rebuild(config.Get().Cache); err != nil {
			logger.Error("cache config reload failed, keeping previous config", zap.Error(err))
			return
		}
		logger.Info("cache config reloaded")
	})

	logger.Info("cache initialized",
		zap.String("dir", dir),
		zap.Int("sites", len(cfg.Sites)),
		zap.Int("rules", len(cfg.Rules)),
	)
	return nil
}

// rebuild compiles the routing table, rule set and origin client from cfg and
// swaps them in atomically. On any error nothing is swapped, so the running
// config is preserved across a bad reload.
func (s *Service) rebuild(cfg config.CacheConfig) error {
	rt, err := buildRouter(cfg)
	if err != nil {
		return err
	}
	rs, err := buildRuleSet(cfg)
	if err != nil {
		return err
	}
	up := buildUpstreamClient(cfg.Upstream)

	s.router.Store(rt)
	s.rules.Store(rs)
	if old := s.upstream.Swap(up); old != nil {
		old.closeIdle()
	}
	return nil
}

// Register wires the cache routes onto the GoFiber app. The stats endpoint is
// registered before the catch-all so it is not shadowed by it.
func Register(app *fiber.App) {
	if svc == nil {
		return
	}
	app.Get("/_cache/stats", svc.handleStats)
	app.All("/*", svc.handleProxy)
}

// Cleanup stops the caretaker and cancels in-flight origin fetches / tailing
// readers so shutdown is prompt.
func Cleanup() {
	if svc == nil {
		return
	}
	if svc.caretaker != nil {
		svc.caretaker.close()
	}
	svc.cancel()
}

func (s *Service) handleStats(c fiber.Ctx) error {
	return c.JSON(s.stats.snapshot(s.store))
}
