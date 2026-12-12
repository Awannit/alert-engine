package backtest

import (
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/Awannit/alert-engine/app/httpx"
	"github.com/Awannit/alert-engine/app/marketdata"
	"github.com/Awannit/alert-engine/app/rule"
	"github.com/gin-gonic/gin"
)

const maxDays = 5000

// Controller serves GET /users/{user_id}/rules/{rule_id}/backtest.
type Controller struct {
	svc   *Service
	rules *rule.Service
	log   *slog.Logger
}

// NewController returns the backtest handler.
func NewController(svc *Service, rules *rule.Service, log *slog.Logger) *Controller {
	return &Controller{svc: svc, rules: rules, log: log}
}

// Register adds the route.
func (h *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/rules/:rule_id/backtest", h.run)
}

func (h *Controller) run(c *gin.Context) {
	days := 30
	if s := c.Query("days"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxDays {
			httpx.Error(c, http.StatusBadRequest, "days: must be a whole number from 1 to 5000")
			return
		}
		days = n
	}
	id, ok := rule.ParseID(c.Param("rule_id"))
	if !ok {
		httpx.Error(c, http.StatusNotFound, "rule not found")
		return
	}
	r, ok := h.rules.Get(c.Param("user_id"), id)
	if !ok {
		httpx.Error(c, http.StatusNotFound, "rule not found")
		return
	}
	alerts, err := h.svc.Run(c.Request.Context(), r, days)
	var verr *rule.ValidationError
	var apiErr *marketdata.APIError
	switch {
	case errors.As(err, &verr):
		httpx.Error(c, http.StatusBadRequest, verr.Error())
	case errors.As(err, &apiErr):
		httpx.Error(c, http.StatusBadRequest, err.Error())
	case err != nil:
		h.log.Warn("backtest", "rule_id", id, "err", err)
		httpx.Error(c, http.StatusBadGateway, "market data unavailable: "+err.Error())
	default:
		c.JSON(http.StatusOK, gin.H{"alerts": alerts})
	}
}
