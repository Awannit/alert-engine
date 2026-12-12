// Package alert lists saved alerts. Alerts are written by the engine in the
// same transaction as the rule state that produced them.
package alert

import (
	"context"
	"encoding/json"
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

// Since returns a user's alerts with detected_at >= since (microseconds),
// oldest first. Ties are ordered by alert_id, so nothing is skipped.
func (p *Repository) Since(ctx context.Context, user string, since int64) ([]Alert, error) {
	rows, err := p.db.Read().QueryContext(ctx, `SELECT alert_id, rule_id, symbol, triggered_at, detected_at, values_json
		FROM alerts WHERE user_id = ? AND detected_at >= ? ORDER BY detected_at, alert_id`, user, since)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []Alert{}
	for rows.Next() {
		var id, rule, trig, det int64
		var a Alert
		var vals string
		if err := rows.Scan(&id, &rule, &a.Symbol, &trig, &det, &vals); err != nil {
			return nil, err
		}
		a.AlertID, a.RuleID = strconv.FormatInt(id, 10), strconv.FormatInt(rule, 10)
		a.TriggeredAt, a.DetectedAt = httpx.FormatTime(trig), httpx.FormatTime(det)
		a.Values = json.RawMessage(vals)
		out = append(out, a)
	}
	return out, rows.Err()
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
	alerts, err := h.repo.Since(c.Request.Context(), c.Param("user_id"), since)
	if err != nil {
		h.log.Error("list alerts", "err", err)
		httpx.Error(c, http.StatusInternalServerError, "could not read alerts")
		return
	}
	c.JSON(http.StatusOK, gin.H{"alerts": alerts})
}
