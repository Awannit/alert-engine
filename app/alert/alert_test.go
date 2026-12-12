package alert

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/Awannit/alert-engine/app/store"
	"github.com/gin-gonic/gin"
)

// Alerts committed together share detected_at. A list longer than a page must
// return each of them once, in order, as one valid JSON document.
func TestListAcrossPages(t *testing.T) {
	db, err := store.Open(filepath.Join(t.TempDir(), "a.db"), false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err := db.Write(func(tx *store.Tx) error {
		_, err := tx.Exec(`INSERT INTO rules(rule_id, user_id, name, symbols, condition, created_at) VALUES(1,'u','r','[]','{}',0)`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	gin.SetMode(gin.TestMode)
	router := gin.New()
	NewController(NewRepository(db), slog.New(slog.NewTextHandler(io.Discard, nil))).Register(router)
	list := func(user string) []Alert {
		t.Helper()
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/users/"+user+"/alerts", nil))
		var body struct{ Alerts []Alert }
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != 200 || body.Alerts == nil {
			t.Fatalf("status %d, %v", w.Code, err)
		}
		return body.Alerts
	}
	if n := len(list("u")); n != 0 {
		t.Fatalf("%d alerts before any", n)
	}
	for _, total := range []int{pageSize, 2*pageSize + 7} {
		have := len(list("u"))
		if err := db.Write(func(tx *store.Tx) error {
			for i := have; i < total; i++ {
				if _, err := tx.InsertAlert(1, "EVAL:A", i+1, store.Times{Triggered: 1}, `{"price":1}`); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		got := list("u")
		if len(got) != total {
			t.Fatalf("%d alerts, want %d", len(got), total)
		}
		for i, a := range got {
			if a.AlertID != strconv.Itoa(i+1) {
				t.Fatalf("alert %d has id %s", i, a.AlertID)
			}
		}
	}
}
