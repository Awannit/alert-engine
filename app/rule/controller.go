package rule

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/Awannit/alert-engine/app/httpx"
	"github.com/gin-gonic/gin"
)

const maxRuleBody = 1 << 20

// Controller exposes the rules API.
type Controller struct {
	svc *Service
	log *slog.Logger
}

// NewController returns the rules HTTP handlers.
func NewController(svc *Service, log *slog.Logger) *Controller {
	return &Controller{svc: svc, log: log}
}

// Register adds the routes.
func (h *Controller) Register(r gin.IRouter) {
	r.POST("/users/:user_id/rules", h.create)
	r.GET("/users/:user_id/rules", h.list)
	r.DELETE("/users/:user_id/rules/:rule_id", h.delete)
}

type ruleJSON struct {
	RuleID    string          `json:"rule_id"`
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
}

// JSON is the API view of a rule.
func JSON(r *Rule) any {
	return ruleJSON{RuleID: strconv.FormatInt(r.ID, 10), Name: r.Name, Symbols: r.Symbols, Condition: r.Condition}
}

func (h *Controller) create(c *gin.Context) {
	body, err := httpx.ReadBody(c, maxRuleBody)
	if err != nil {
		httpx.Error(c, http.StatusBadRequest, err.Error())
		return
	}
	r, err := h.svc.Create(c.Param("user_id"), body)
	var ve *ValidationError
	if errors.As(err, &ve) {
		httpx.Error(c, http.StatusBadRequest, ve.Msg)
		return
	}
	if err != nil {
		h.log.Error("create rule", "err", err)
		httpx.Error(c, http.StatusInternalServerError, "could not save the rule")
		return
	}
	c.JSON(http.StatusCreated, gin.H{"rule_id": strconv.FormatInt(r.ID, 10)})
}

func (h *Controller) list(c *gin.Context) {
	rules := h.svc.List(c.Param("user_id"))
	out := make([]any, 0, len(rules))
	for _, r := range rules {
		out = append(out, JSON(r))
	}
	c.JSON(http.StatusOK, gin.H{"rules": out})
}

func (h *Controller) delete(c *gin.Context) {
	id, ok := ParseID(c.Param("rule_id"))
	if !ok {
		httpx.Error(c, http.StatusNotFound, "rule not found")
		return
	}
	found, err := h.svc.Delete(c.Param("user_id"), id)
	if err != nil {
		h.log.Error("delete rule", "err", err)
		httpx.Error(c, http.StatusInternalServerError, "could not delete the rule")
		return
	}
	if !found {
		httpx.Error(c, http.StatusNotFound, "rule not found")
		return
	}
	c.Status(http.StatusNoContent)
}

// ParseID reads a rule_id path parameter.
func ParseID(s string) (int64, bool) {
	id, err := strconv.ParseInt(s, 10, 64)
	return id, err == nil && id > 0
}
