package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/Awannit/alert-engine/app/httpx"
	"github.com/Awannit/alert-engine/app/rule"
	"github.com/gin-gonic/gin"
)

const maxEvalBody = 10 << 20

// Controller serves POST /eval/ticks. The endpoint is public by contract.
type Controller struct {
	eng *Engine
	log *slog.Logger
}

// NewController returns the eval handlers.
func NewController(eng *Engine, log *slog.Logger) *Controller {
	return &Controller{eng: eng, log: log}
}

// Register adds the route.
func (h *Controller) Register(r gin.IRouter) {
	r.POST("/eval/ticks", h.ticks)
}

func (h *Controller) ticks(c *gin.Context) {
	body, err := httpx.ReadBody(c, maxEvalBody)
	if err != nil {
		httpx.Error(c, http.StatusBadRequest, err.Error())
		return
	}
	ticks, err := ParseTicks(body)
	if err != nil {
		httpx.Error(c, http.StatusBadRequest, err.Error())
		return
	}
	err = h.eng.ProcessEval(ticks)
	var te *TickError
	switch {
	case errors.As(err, &te):
		httpx.Error(c, http.StatusBadRequest, te.Error())
		return
	case err != nil:
		h.log.Error("eval ticks", "err", err)
		httpx.Error(c, http.StatusInternalServerError, "could not save the ticks; nothing was applied")
		return
	}
	c.JSON(http.StatusOK, gin.H{"accepted": len(ticks)})
}

// ParseTicks validates a request body. Errors name the tick to fix.
func ParseTicks(body []byte) ([]Tick, error) {
	var req struct {
		Ticks *[]json.RawMessage `json:"ticks"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf(`body: must be {"ticks": [{"symbol", "price", "timestamp"}, ...]}`)
	}
	if req.Ticks == nil {
		return nil, fmt.Errorf(`ticks: is required, an array of {"symbol", "price", "timestamp"}`)
	}
	out := make([]Tick, 0, len(*req.Ticks))
	for i, raw := range *req.Ticks {
		t, err := parseTick(raw)
		if err != nil {
			return nil, &TickError{Index: i, Msg: err.Error()}
		}
		out = append(out, t)
	}
	return out, nil
}

func parseTick(raw json.RawMessage) (Tick, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil || m == nil {
		return Tick{}, errors.New(`must be an object {"symbol", "price", "timestamp"}`)
	}
	var sym string
	if err := json.Unmarshal(m["symbol"], &sym); err != nil || strings.TrimSpace(sym) == "" {
		return Tick{}, errors.New("symbol: is required, a string like \"EVAL:A\"")
	}
	sym = rule.NormalizeSymbol(sym)
	if !rule.IsEval(sym) || sym == rule.EvalPrefix {
		return Tick{}, fmt.Errorf("symbol: %q must start with %q; real symbols come only from the live stream", sym, rule.EvalPrefix)
	}
	price, ok := jsonNumber(m["price"])
	if !ok || math.IsNaN(price) || math.IsInf(price, 0) {
		return Tick{}, errors.New("price: is required, a number")
	}
	ts, err := jsonTime(m["timestamp"])
	if err != nil {
		return Tick{}, fmt.Errorf("timestamp: %v", err)
	}
	return Tick{Symbol: sym, Price: price, TS: ts}, nil
}

func jsonNumber(raw json.RawMessage) (float64, bool) {
	if raw == nil {
		return 0, false
	}
	var f float64
	if json.Unmarshal(raw, &f) == nil {
		return f, true
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if f, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil {
			return f, true
		}
	}
	return 0, false
}

// jsonTime accepts an RFC 3339 string, or Unix seconds or milliseconds.
func jsonTime(raw json.RawMessage) (int64, error) {
	if raw == nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return 0, errors.New("is required, an RFC 3339 time like 2026-12-12T15:00:00.120Z")
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		t, err := httpx.ParseTime(s)
		if err != nil {
			return 0, err
		}
		return t.UnixMicro(), nil
	}
	var f float64
	if json.Unmarshal(raw, &f) == nil {
		if f > 1e11 {
			return int64(f * 1000), nil
		}
		return int64(f * 1e6), nil
	}
	return 0, errors.New("must be an RFC 3339 time like 2026-12-12T15:00:00.120Z")
}
