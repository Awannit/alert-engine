// Package alert lists saved alerts. Alerts are written by the engine in the
// same transaction as the rule state that produced them.
package alert

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/Awannit/alert-engine/app/httpx"
	"github.com/Awannit/alert-engine/app/store"
	"github.com/gin-gonic/gin"
)

// Alert is the API view of one alert.
type Alert struct {
	AlertID     string          `json:"alert_id"`
	RuleID      string          `json:"rule_id"`
	Symbol      string          `json:"symbol"`
	TriggeredAt string          `json:"triggered_at"`
	DetectedAt  string          `json:"detected_at"`
	Values      json.RawMessage `json:"values"`
}

// Repository reads alerts.
type Repository struct{ db *store.Store }

// NewRepository returns an alert repository.
func NewRepository(db *store.Store) *Repository { return &Repository{db: db} }

// pageSize bounds how many alerts are held in memory, and how long one read
// runs, however long a user's history is.
const pageSize = 1000

// Each calls fn with a user's alerts with detected_at >= since (microseconds),
// oldest first, a page at a time. Ties are ordered by alert_id, so nothing is
// skipped between pages. It calls fn at least once, with an empty page if the
// user has no alerts.
func (p *Repository) Each(ctx context.Context, user string, since int64, fn func([]Alert) error) error {
	after := int64(-1) // the last alert_id delivered at detected_at == since
	for {
		page := make([]Alert, 0, 16)
		rows, err := p.db.Read().QueryContext(ctx, `SELECT alert_id, rule_id, symbol, triggered_at, detected_at, values_json
			FROM alerts WHERE user_id = ? AND (detected_at, alert_id) > (?, ?) ORDER BY detected_at, alert_id LIMIT ?`,
			user, since, after, pageSize)
		if err != nil {
			return err
		}
		for rows.Next() {
			var rule, trig int64
			var a Alert
			var vals string
			if err := rows.Scan(&after, &rule, &a.Symbol, &trig, &since, &vals); err != nil {
				_ = rows.Close()
				return err
			}
			a.AlertID, a.RuleID = strconv.FormatInt(after, 10), strconv.FormatInt(rule, 10)
			a.TriggeredAt, a.DetectedAt = httpx.FormatTime(trig), httpx.FormatTime(since)
			a.Values = json.RawMessage(vals)
			page = append(page, a)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		if err := fn(page); err != nil {
			return err
		}
		if len(page) < pageSize {
			return nil
		}
	}
}

// Since returns all of Each's pages as one list.
func (p *Repository) Since(ctx context.Context, user string, since int64) ([]Alert, error) {
	out := []Alert{}
	err := p.Each(ctx, user, since, func(page []Alert) error {
		out = append(out, page...)
		return nil
	})
	return out, err
}

// Controller serves GET /users/{user_id}/alerts.
type Controller struct {
	repo *Repository
	log  *slog.Logger
}

// NewController returns the alert handlers.
func NewController(repo *Repository, log *slog.Logger) *Controller {
	return &Controller{repo: repo, log: log}
}

// Register adds the route.
func (h *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/alerts", h.list)
}

func (h *Controller) list(c *gin.Context) {
	var since int64
	if s := c.Query("since"); s != "" {
		t, err := httpx.ParseTime(s)
		if err != nil {
			httpx.Error(c, http.StatusBadRequest, "since: "+err.Error())
			return
		}
		since = t.UnixMicro() // drops sub-microsecond digits, so the bound stays inclusive
	}
	// The body is written page by page. An error before the first page is a
	// 500; after it the reply is cut off, which is invalid JSON rather than a
	// silently short list.
	sent := 0
	err := h.repo.Each(c.Request.Context(), c.Param("user_id"), since, func(page []Alert) error {
		var buf bytes.Buffer
		if !c.Writer.Written() {
			c.Header("Content-Type", "application/json; charset=utf-8")
			c.Status(http.StatusOK)
			buf.WriteString(`{"alerts":[`)
		}
		for _, a := range page {
			b, err := json.Marshal(a)
			if err != nil {
				return err
			}
			if sent > 0 {
				buf.WriteByte(',')
			}
			buf.Write(b)
			sent++
		}
		if len(page) < pageSize {
			buf.WriteString("]}")
		}
		_, err := c.Writer.Write(buf.Bytes())
		return err
	})
	if err != nil {
		h.log.Error("list alerts", "err", err)
		if !c.Writer.Written() {
			httpx.Error(c, http.StatusInternalServerError, "could not read alerts")
			return
		}
		panic(http.ErrAbortHandler) // drop the connection
	}
}
