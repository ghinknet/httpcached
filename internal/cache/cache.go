package cache

import (
	"context"
	"sync"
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
	// waitCtx is cancelled the moment shutdown starts, releasing clients blocked
	// on a slow origin while the detached fills run to completion under ctx.
	waitCtx    context.Context
	waitCancel context.CancelFunc
	stopOnce   *sync.Once

	store     *Store
	stats     *Stats
	admission *admissionFilter
	negative  *negativeCache

	// validating gates origin work per cache key for the stale path
	// (revalidation and background refresh), which does not go through the
	// downloader's own merge and so needs its own single-flight.
	validating *keyedMutex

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

	s, err := newService(cfg, store)
	if err != nil {
		return err
	}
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

// newService assembles a Service around an existing store. It is the only
// constructor of a request-serving Service, so tests exercise exactly the wiring
// production gets; the caller decides whether to start the caretaker.
func newService(cfg config.CacheConfig, store *Store) (*Service, error) {
	ctx, cancel := context.WithCancel(context.Background())
	waitCtx, waitCancel := context.WithCancel(ctx)
	s := &Service{
		ctx:        ctx,
		cancel:     cancel,
		waitCtx:    waitCtx,
		waitCancel: waitCancel,
		stopOnce:   new(sync.Once),
		store:      store,
		stats:      &Stats{},
		admission:  newAdmissionFilter(cfg.Admission.WindowSize),
		negative:   newNegativeCache(cfg.Admission.WindowSize),
		validating: newKeyedMutex(),
	}
	if err := s.rebuild(cfg); err != nil {
		cancel()
		return nil, err
	}
	s.downloader = newDownloader(store, func() *upstreamClient { return s.upstream.Load() }, ctx, waitCtx, s.stats)
	// The popularity record is retired when the fetch settles, so requests that
	// arrive during the fill keep coalescing into it.
	s.downloader.onSettled = s.admission.forget
	s.downloader.onNotFound = s.negative.mark
	s.caretaker = newCaretaker(store, s.stats, parseDurationOr(cfg.Storage.CaretakerInterval, 5*time.Minute))
	return s, nil
}

// StopServing releases every client blocked waiting on the origin, without
// aborting the fills themselves. Call it before draining the HTTP server so
// shutdown does not spend its whole grace period on requests that will never be
// answered.
func StopServing() {
	if svc != nil {
		svc.waitCancel()
	}
}

// stop ends background work: the caretaker ticker and every in-flight origin
// fetch or tailing reader. Safe to call more than once.
func (s *Service) stop() {
	s.stopOnce.Do(func() {
		if s.caretaker != nil {
			s.caretaker.close()
		}
		s.cancel()
	})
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
	up := buildUpstreamClient(cfg.Upstream, s.stats)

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
	svc.stop()
}

func (s *Service) handleStats(c fiber.Ctx) error {
	return c.JSON(s.stats.snapshot(s.store))
}
