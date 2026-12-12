// Package httpx holds the shared HTTP pieces: JSON errors, time formatting
// and the Gin middleware every route uses.
package httpx

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// Error writes {"error": msg}, the one error shape of the API.
func Error(c *gin.Context, status int, msg string) {
	c.AbortWithStatusJSON(status, gin.H{"error": msg})
}

// ReadBody reads a request body up to limit bytes.
func ReadBody(c *gin.Context, limit int64) ([]byte, error) {
	b, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, limit))
	var tooBig *http.MaxBytesError
	if errors.As(err, &tooBig) {
		return nil, errors.New("body: larger than the limit")
	}
	return b, err
}

// FormatTime prints a microsecond timestamp as RFC 3339 UTC with milliseconds.
func FormatTime(us int64) string {
	return time.UnixMicro(us).UTC().Format("2006-01-02T15:04:05.000Z07:00")
}

// ParseTime accepts RFC 3339 with or without fractions; a trailing "Z" or an
// offset is required by RFC 3339, but a missing zone is read as UTC.
func ParseTime(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, nil
	}
	for _, layout := range []string{"2006-01-02T15:04:05.999999999", "2006-01-02 15:04:05.999999999", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t, nil
		}
	}
	return time.Time{}, errors.New("not an RFC 3339 time like 2026-12-12T15:00:00.120Z")
}

// Recovery turns a panic in a handler into a JSON 500.
func Recovery(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if r := recover(); r != nil {
				log.Error("handler panic", "path", c.FullPath(), "panic", r)
				Error(c, http.StatusInternalServerError, "internal error")
			}
		}()
		c.Next()
	}
}

// Logger logs server errors and slow requests; normal requests are not
// logged, so heavy load does not turn into heavy logging.
func Logger(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		d := time.Since(start)
		st := c.Writer.Status()
		if st >= 500 || d > 2*time.Second {
			log.Warn("request", "method", c.Request.Method, "route", c.FullPath(), "status", st, "ms", d.Milliseconds())
		}
	}
}

// NotFound answers unknown routes in the API's error shape.
func NotFound(c *gin.Context) {
	Error(c, http.StatusNotFound, "no route "+c.Request.Method+" "+c.Request.URL.Path+": see GET /openapi.json")
}
