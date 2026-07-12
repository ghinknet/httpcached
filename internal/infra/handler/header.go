package handler

import (
	"httpcached/internal/meta"

	"github.com/gofiber/fiber/v3"
)

// CustomHeader sets custom header
func CustomHeader(c fiber.Ctx) error {
	c.Set(meta.PoweredByHeader, meta.PoweredByText)

	return c.Next()
}
