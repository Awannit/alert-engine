package store

import (
	"database/sql"
	"path/filepath"
	"testing"
)

// A database written before alerts had source and arrival times gains the
// columns and keeps its rows.
func TestOpenUpgradesAnOlderDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Exec(`CREATE TABLE alerts (alert_id INTEGER PRIMARY KEY AUTOINCREMENT, user_id TEXT NOT NULL,
		rule_id INTEGER NOT NULL, symbol TEXT NOT NULL, fire_no INTEGER NOT NULL, triggered_at INTEGER NOT NULL,
		detected_at INTEGER NOT NULL, values_json TEXT NOT NULL, UNIQUE (rule_id, symbol, fire_no));
		INSERT INTO alerts VALUES (1, 'u', 1, 'EVAL:A', 1, 5, 6, '{}')`); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second open finds the columns already there
		s, err := Open(path, false)
		if err != nil {
			t.Fatal(err)
		}
		var n int
		if err := s.Read().QueryRow(`SELECT COUNT(*) FROM alerts WHERE source_at IS NULL AND received_at IS NULL`).Scan(&n); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
