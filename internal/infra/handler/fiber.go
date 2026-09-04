package handler

import (
	"fmt"
	"httpcached/internal/cache"
	"httpcached/internal/infra/config"
	"httpcached/internal/infra/logger"

	"github.com/go-playground/validator/v10"
	fiberzap "github.com/gofiber/contrib/v3/zap"
	"github.com/gofiber/fiber/v3"
	recoverer "github.com/gofiber/fiber/v3/middleware/recover"
	"github.com/gofiber/fiber/v3/middleware/requestid"
	"github.com/gofiber/utils/v2"
	"go.gh.ink/json/v2"
	"go.gh.ink/toolbox/fiber/v3/ip"
	"go.uber.org/zap"
)

// structValidator struct implementation
type structValidator struct {
	validate *validator.Validate
}

// Validate method implementation
func (v *structValidator) Validate(out any) error {
	return v.validate.Struct(out)
}

// fiberAPP provides a GoFiber app
func fiberAPP() *fiber.App {
	// BodyLimit caps the accepted request body size. Fall back to GoFiber's
	// 4 MiB default when the operator leaves server.body_limit unset (0).
	bodyLimit := config.Get().Server.BodyLimit
	if bodyLimit <= 0 {
		bodyLimit = 4 * 1024 * 1024
	}

	app := fiber.New(fiber.Config{
		JSONEncoder:     json.MarshalV1,
		JSONDecoder:     json.UnmarshalV1,
		ProxyHeader:     fiber.HeaderXForwardedFor,
		StructValidator: &structValidator{validate: validator.New()},
		BodyLimit:       bodyLimit,
	})

	// Use recoverer
	app.Use(recoverer.New())

	// Use requestID middleware
	app.Use(requestid.New(requestid.Config{
		Next:      nil,
		Header:    fiber.HeaderXRequestID,
		Generator: utils.UUIDv4,
	}))

	// Use global logger
	app.Use(fiberzap.New(fiberzap.Config{
		Logger: logger.L,
		Fields: []string{"latency", "status", "method", "url", "requestId", "ua"},
		FieldsFunc: func(c fiber.Ctx) []zap.Field {
			return []zap.Field{
				zap.String("ip", ip.GetIP(c)),
			}
		},
	}))

	// Use customer header middleware
	app.Use(CustomHeader)

	return app
}

// Run runs an HTTP server in a goroutine
func Run() *fiber.App {
	// Create GoFiber app
	app := fiberAPP()

	// Register the reverse-proxy cache routes (/_cache/stats + catch-all)
	// before the listener starts accepting connections.
	cache.Register(app)

	addr := fmt.Sprintf("%s:%d", config.Get().Server.Host, config.Get().Server.Port)

	// Start HTTP server with GoFiber native listener in a goroutine
	go func() {
		if err := app.Listen(addr, fiber.ListenConfig{
			DisableStartupMessage: true,
		}); err != nil {
			logger.L.Error("Failed to start HTTP server", zap.Error(err))
		}
	}()

	if config.Debug {
		host := config.Get().Server.Host
		if host == "" {
			host = "[::]"
		}
		visit := host
		if host == "[::]" || host == "0.0.0.0" {
			visit = "localhost"
		}

		logger.L.Info(fmt.Sprintf("Server is running on %s:%d", host, config.Get().Server.Port))
		logger.L.Debug(fmt.Sprintf("Visit by %s:%d", visit, config.Get().Server.Port))
	}

	return app
}
