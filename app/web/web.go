// Package web serves the dashboard and the API explorer. Both are static
// files that call the public API from the browser: no rule is evaluated and
// no data is mocked here.
package web

import (
	"embed"
	"net/http"

	"github.com/gin-gonic/gin"
)

//go:embed static
var files embed.FS

const (
	html, css, js = "text/html; charset=utf-8", "text/css; charset=utf-8", "text/javascript; charset=utf-8"

	// The dashboard loads nothing from other hosts.
	appPolicy = "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
	// The explorer loads Swagger UI from a CDN, pinned by hash in docs.html.
	docsPolicy = "default-src 'self'; script-src 'self' https://cdn.jsdelivr.net; " +
		"style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; img-src 'self' data:; " +
		"object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
)

// Pages serves the web pages.
type Pages struct{}

// Register adds the routes.
func (Pages) Register(r gin.IRouter) {
	r.GET("/", file("static/index.html", html, appPolicy))
	r.GET("/ui/app.js", file("static/app.js", js, appPolicy))
	r.GET("/ui/style.css", file("static/style.css", css, appPolicy))
	r.GET("/docs", file("static/docs.html", html, docsPolicy))
	r.GET("/ui/docs.js", file("static/docs.js", js, docsPolicy))
}

func file(name, contentType, policy string) gin.HandlerFunc {
	data, err := files.ReadFile(name)
	if err != nil {
		panic(err) // an embedded file that is missing is a build mistake
	}
	return func(c *gin.Context) {
		c.Header("Content-Security-Policy", policy)
		c.Header("X-Content-Type-Options", "nosniff")
		c.Header("Cache-Control", "no-cache")
		c.Data(http.StatusOK, contentType, data)
	}
}
