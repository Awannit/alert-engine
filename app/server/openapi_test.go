package server_test

// These tests hold openapi.json to the real router: every route is listed,
// every documented request example is accepted, and every response has the
// documented shape.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/Awannit/alert-engine/app/alert"
	"github.com/Awannit/alert-engine/app/backtest"
	"github.com/Awannit/alert-engine/app/engine"
	"github.com/Awannit/alert-engine/app/marketdata"
	"github.com/Awannit/alert-engine/app/rule"
	"github.com/Awannit/alert-engine/app/server"
	"github.com/Awannit/alert-engine/app/store"
	"github.com/gin-gonic/gin"
)

type market struct{}

func (market) DailyCloses(context.Context, string, int) ([]marketdata.Candle, error) {
	return []marketdata.Candle{{Date: "2026-11-09", Close: 90}, {Date: "2026-11-10", Close: 90}, {Date: "2026-11-11", Close: 110}}, nil
}

func (market) DailyIndicator(context.Context, *rule.Indicator, string, int) (map[string]float64, error) {
	return map[string]float64{"2026-11-09": 100, "2026-11-10": 100, "2026-11-11": 100}, nil
}

func (market) Field(context.Context, string, string) (rule.Value, error) { return rule.Num(10), nil }

type spec struct {
	Paths      map[string]map[string]json.RawMessage `json:"paths"`
	Components struct {
		Schemas map[string]map[string]any `json:"schemas"`
	} `json:"components"`
}

type operation struct {
	RequestBody struct {
		Content map[string]struct {
			Example  json.RawMessage `json:"example"`
			Examples map[string]struct {
				Value json.RawMessage `json:"value"`
			} `json:"examples"`
		} `json:"content"`
	} `json:"requestBody"`
	Responses map[string]struct {
		Content map[string]struct {
			Schema  map[string]any `json:"schema"`
			Example any            `json:"example"`
		} `json:"content"`
	} `json:"responses"`
}

type api struct {
	t      *testing.T
	router *gin.Engine
	spec   spec
}

func newAPI(t *testing.T) *api {
	t.Helper()
	db, err := store.Open(filepath.Join(t.TempDir(), "spec.db"), false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	index := rule.NewIndex()
	rules := rule.NewService(db, index, 500)
	eng := engine.New(db, index, log)
	router := server.New(log, func() any { return nil },
		rule.NewController(rules, log),
		alert.NewController(alert.NewRepository(db), log),
		engine.NewController(eng, log),
		backtest.NewController(backtest.NewService(market{}, 1), rules, log))
	a := &api{t: t, router: router}
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if err := json.Unmarshal(w.Body.Bytes(), &a.spec); err != nil {
		t.Fatalf("openapi.json: %v", err)
	}
	return a
}

func (a *api) operation(method, path string) operation {
	a.t.Helper()
	var op operation
	raw, ok := a.spec.Paths[path][strings.ToLower(method)]
	if !ok {
		a.t.Fatalf("%s %s is not in openapi.json", method, path)
	}
	if err := json.Unmarshal(raw, &op); err != nil {
		a.t.Fatal(err)
	}
	return op
}

// call sends a request and checks the reply against what openapi.json says
// for that operation and status.
func (a *api) call(method, path, url, body string, status int) []byte {
	a.t.Helper()
	w := httptest.NewRecorder()
	a.router.ServeHTTP(w, httptest.NewRequest(method, url, strings.NewReader(body)))
	if w.Code != status {
		a.t.Fatalf("%s %s: status %d, want %d: %s", method, url, w.Code, status, w.Body)
	}
	resp, ok := a.operation(method, path).Responses[fmt.Sprint(status)]
	if !ok {
		a.t.Fatalf("%s %s: status %d is not documented", method, path, status)
	}
	content, ok := resp.Content["application/json"]
	if !ok {
		if w.Body.Len() != 0 {
			a.t.Fatalf("%s %s: documented without a body, got %s", method, url, w.Body)
		}
		return nil
	}
	a.check(method+" "+url, content.Schema, w.Body.Bytes())
	if content.Example != nil {
		example, err := json.Marshal(content.Example)
		if err != nil {
			a.t.Fatal(err)
		}
		a.check(method+" "+path+" example", content.Schema, example)
	}
	return w.Body.Bytes()
}

func (a *api) check(what string, schema map[string]any, raw []byte) {
	a.t.Helper()
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		a.t.Fatalf("%s: not JSON: %v", what, err)
	}
	if err := a.validate("$", schema, v); err != nil {
		a.t.Errorf("%s: %v\n%s", what, err, raw)
	}
}

// validate supports the part of JSON Schema that openapi.json uses.
func (a *api) validate(at string, s map[string]any, v any) error {
	if ref, ok := s["$ref"].(string); ok {
		target, ok := a.spec.Components.Schemas[strings.TrimPrefix(ref, "#/components/schemas/")]
		if !ok {
			return fmt.Errorf("%s: unknown schema %s", at, ref)
		}
		return a.validate(at, target, v)
	}
	if options, ok := s["oneOf"].([]any); ok {
		matched := 0
		for _, o := range options {
			if a.validate(at, o.(map[string]any), v) == nil {
				matched++
			}
		}
		if matched != 1 {
			return fmt.Errorf("%s: matches %d of the oneOf schemas", at, matched)
		}
	}
	if t, ok := s["type"]; ok {
		types, isList := t.([]any)
		if !isList {
			types = []any{t}
		}
		if !slices.ContainsFunc(types, func(want any) bool { return isType(want, v) }) {
			return fmt.Errorf("%s: %v is not %v", at, v, t)
		}
	}
	if enum, ok := s["enum"].([]any); ok && !slices.Contains(enum, v) {
		return fmt.Errorf("%s: %v is not one of %v", at, v, enum)
	}
	if p, ok := s["pattern"].(string); ok {
		if str, isStr := v.(string); isStr && !regexp.MustCompile(p).MatchString(str) {
			return fmt.Errorf("%s: %q does not match %s", at, str, p)
		}
	}
	if list, ok := v.([]any); ok {
		if items, ok := s["items"].(map[string]any); ok {
			for i, item := range list {
				if err := a.validate(fmt.Sprintf("%s[%d]", at, i), items, item); err != nil {
					return err
				}
			}
		}
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	props, _ := s["properties"].(map[string]any)
	required, _ := s["required"].([]any)
	for _, r := range required {
		if _, ok := obj[fmt.Sprint(r)]; !ok {
			return fmt.Errorf("%s: %v is missing", at, r)
		}
	}
	for k, val := range obj {
		sub, known := props[k].(map[string]any)
		if !known {
			switch extra := s["additionalProperties"].(type) {
			case map[string]any:
				sub = extra
			case bool:
				if !extra {
					return fmt.Errorf("%s: %s is not documented", at, k)
				}
				continue
			default:
				continue
			}
		}
		if err := a.validate(at+"."+k, sub, val); err != nil {
			return err
		}
	}
	return nil
}

func isType(want, v any) bool {
	switch x := v.(type) {
	case string:
		return want == "string"
	case float64:
		return want == "number" || want == "integer" && x == float64(int64(x))
	case bool:
		return want == "boolean"
	case []any:
		return want == "array"
	case map[string]any:
		return want == "object"
	}
	return false
}

func TestSpecListsEveryRoute(t *testing.T) {
	a := newAPI(t)
	param := regexp.MustCompile(`:(\w+)`)
	var routes, documented []string
	for _, r := range a.router.Routes() {
		routes = append(routes, r.Method+" "+param.ReplaceAllString(r.Path, "{$1}"))
	}
	for path, item := range a.spec.Paths {
		for method := range item {
			if method != "parameters" {
				documented = append(documented, strings.ToUpper(method)+" "+path)
			}
		}
	}
	slices.Sort(routes)
	slices.Sort(documented)
	if !slices.Equal(routes, documented) {
		t.Fatalf("routes and openapi.json differ\nrouter:     %v\ndocumented: %v", routes, documented)
	}
}

func TestSpecExamplesWork(t *testing.T) {
	a := newAPI(t)
	const rules, one = "/users/{user_id}/rules", "/users/{user_id}/rules/{rule_id}"
	const alerts, bt = "/users/{user_id}/alerts", one + "/backtest"

	ids := map[string]string{}
	for name, ex := range a.operation("POST", rules).RequestBody.Content["application/json"].Examples {
		a.check("example "+name, map[string]any{"$ref": "#/components/schemas/RuleInput"}, ex.Value)
		var made struct {
			RuleID string `json:"rule_id"`
		}
		if err := json.Unmarshal(a.call("POST", rules, "/users/demo/rules", string(ex.Value), 201), &made); err != nil {
			t.Fatal(err)
		}
		ids[name] = made.RuleID
	}
	a.call("POST", rules, "/users/demo/rules", `{"name":"x"}`, 400)
	a.call("GET", rules, "/users/demo/rules", "", 200)

	ticks := a.operation("POST", "/eval/ticks").RequestBody.Content["application/json"].Example
	a.check("tick example", map[string]any{"$ref": "#/components/schemas/TickRequest"}, ticks)
	a.call("POST", "/eval/ticks", "/eval/ticks", string(ticks), 200)
	a.call("POST", "/eval/ticks", "/eval/ticks", string(ticks), 400) // goes back in time

	var got struct {
		Alerts []any `json:"alerts"`
	}
	if err := json.Unmarshal(a.call("GET", alerts, "/users/demo/alerts?since=2026-12-12T00:00:00Z", "", 200), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Alerts) != 1 {
		t.Fatalf("the documented ticks should fire the documented rule once, got %d alerts", len(got.Alerts))
	}
	a.call("GET", alerts, "/users/demo/alerts?since=soon", "", 400)

	a.call("GET", bt, "/users/demo/rules/"+ids["daily"]+"/backtest?days=2", "", 200)
	a.call("GET", bt, "/users/demo/rules/"+ids["fundamentals"]+"/backtest", "", 200)
	a.call("GET", bt, "/users/demo/rules/"+ids["nested"]+"/backtest", "", 400)
	a.call("GET", bt, "/users/demo/rules/999/backtest", "", 404)

	a.call("DELETE", one, "/users/demo/rules/"+ids["daily"], "", 204)
	a.call("DELETE", one, "/users/demo/rules/"+ids["daily"], "", 404)

	a.call("GET", "/healthz", "/healthz", "", 200)
}
