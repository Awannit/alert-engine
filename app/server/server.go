// Package server builds the HTTP router and the operational endpoints.
package server

import (
	_ "embed"
	"log/slog"
	"net/http"
	"runtime"
	"time"

	"github.com/Awannit/alert-engine/app/httpx"
	"github.com/gin-gonic/gin"
)

//go:embed openapi.json
var openapi []byte

// Registrar is anything that adds routes.
type Registrar interface{ Register(gin.IRouter) }

// New returns the router with explicit middleware and every route.
func New(log *slog.Logger, metrics func() any, parts ...Registrar) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(httpx.Recovery(log), httpx.Logger(log))
	r.HandleMethodNotAllowed = true
	r.NoRoute(httpx.NotFound)
	r.NoMethod(func(c *gin.Context) {
		httpx.Error(c, http.StatusMethodNotAllowed, "method "+c.Request.Method+" not allowed on "+c.Request.URL.Path)
	})
	start := time.Now()
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok", "uptime_s": int(time.Since(start).Seconds())})
	})
	r.GET("/openapi.json", func(c *gin.Context) { c.Data(http.StatusOK, "application/json", openapi) })
	r.GET("/metrics", func(c *gin.Context) {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		c.JSON(http.StatusOK, gin.H{
			"uptime_s":   int(time.Since(start).Seconds()),
			"goroutines": runtime.NumGoroutine(),
			"heap_mb":    float64(m.HeapAlloc) / (1 << 20),
			"sys_mb":     float64(m.Sys) / (1 << 20),
			"engine":     metrics(),
		})
	})
	for _, p := range parts {
		p.Register(r)
	}
	return r
}
