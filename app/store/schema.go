package store

import (
	"database/sql"
	"errors"
	"fmt"
)

// schema is applied once; IF NOT EXISTS makes a restart a no-op.
// All times are integer microseconds since the Unix epoch (UTC).
const schema = `
CREATE TABLE IF NOT EXISTS rules (
	rule_id    INTEGER PRIMARY KEY AUTOINCREMENT,
	user_id    TEXT    NOT NULL,
	name       TEXT    NOT NULL,
	symbols    TEXT    NOT NULL,
	condition  TEXT    NOT NULL,
	created_at INTEGER NOT NULL,
	deleted_at INTEGER
);
CREATE INDEX IF NOT EXISTS rules_user ON rules(user_id, rule_id);

CREATE TABLE IF NOT EXISTS pair_state (
	rule_id    INTEGER NOT NULL,
	symbol     TEXT    NOT NULL,
	state      INTEGER NOT NULL,
	fire_count INTEGER NOT NULL,
	PRIMARY KEY (rule_id, symbol)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pair_state_symbol ON pair_state(symbol);

CREATE TABLE IF NOT EXISTS alerts (
	alert_id     INTEGER PRIMARY KEY AUTOINCREMENT,
	user_id      TEXT    NOT NULL,
	rule_id      INTEGER NOT NULL,
	symbol       TEXT    NOT NULL,
	fire_no      INTEGER NOT NULL,
	triggered_at INTEGER NOT NULL,
	detected_at  INTEGER NOT NULL,
	values_json  TEXT    NOT NULL,
	source_at    INTEGER,
	received_at  INTEGER,
	UNIQUE (rule_id, symbol, fire_no)
);
CREATE INDEX IF NOT EXISTS alerts_user_time ON alerts(user_id, detected_at, alert_id);

CREATE TABLE IF NOT EXISTS news_seen (
	rule_id INTEGER NOT NULL,
	symbol  TEXT    NOT NULL,
	news_id TEXT    NOT NULL,
	PRIMARY KEY (rule_id, symbol, news_id)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS eval_symbol (
	symbol       TEXT PRIMARY KEY,
	last_ts      INTEGER NOT NULL,
	last_price   REAL    NOT NULL,
	prev_valid   INTEGER NOT NULL,
	open_candles TEXT    NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS eval_candles (
	symbol   TEXT    NOT NULL,
	interval TEXT    NOT NULL,
	start    INTEGER NOT NULL,
	close    REAL    NOT NULL,
	PRIMARY KEY (symbol, interval, start)
) WITHOUT ROWID;
`

// added lists columns that databases created by earlier versions lack.
var added = []struct{ table, column, kind string }{
	{"alerts", "source_at", "INTEGER"},
	{"alerts", "received_at", "INTEGER"},
}

func migrate(db *sql.DB) error {
	if _, err := db.Exec(schema); err != nil {
		return err
	}
	for _, c := range added {
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = ?`, c.table, c.column).Scan(&n); err != nil {
			return err
		}
		if n > 0 {
			continue
		}
		if _, err := db.Exec("ALTER TABLE " + c.table + " ADD COLUMN " + c.column + " " + c.kind); err != nil {
			return fmt.Errorf("add %s.%s: %w", c.table, c.column, err)
		}
	}
	return nil
}

// writeStmts are prepared once on the writer connection and bound to each
// group transaction, so the hot path never re-parses SQL.
type writeStmts struct {
	insAlert, upPair, upEvalSym, insCandle *sql.Stmt
}

func prepare(db *sql.DB) (writeStmts, error) {
	var w writeStmts
	var err error
	p := func(q string) *sql.Stmt {
		if err != nil {
			return nil
		}
		var s *sql.Stmt
		if s, err = db.Prepare(q); err != nil {
			err = fmt.Errorf("prepare %q: %w", q, err)
		}
		return s
	}
	// An alert is saved only while its rule is active, so a delete and a
	// tick are settled by commit order.
	w.insAlert = p(`INSERT INTO alerts(user_id, rule_id, symbol, fire_no, triggered_at, detected_at, values_json, source_at, received_at)
		SELECT user_id, rule_id, ?, ?, ?, ?, ?, ?, ? FROM rules WHERE rule_id = ? AND deleted_at IS NULL
		ON CONFLICT DO NOTHING`)
	w.upPair = p(`INSERT INTO pair_state(rule_id, symbol, state, fire_count) VALUES(?, ?, ?, ?)
		ON CONFLICT(rule_id, symbol) DO UPDATE SET state = excluded.state, fire_count = excluded.fire_count`)
	w.upEvalSym = p(`INSERT INTO eval_symbol(symbol, last_ts, last_price, prev_valid, open_candles) VALUES(?, ?, ?, ?, ?)
		ON CONFLICT(symbol) DO UPDATE SET last_ts = excluded.last_ts, last_price = excluded.last_price,
		prev_valid = excluded.prev_valid, open_candles = excluded.open_candles`)
	w.insCandle = p(`INSERT OR REPLACE INTO eval_candles(symbol, interval, start, close) VALUES(?, ?, ?, ?)`)
	return w, err
}

func (w writeStmts) in(tx *sql.Tx) writeStmts {
	return writeStmts{
		insAlert: tx.Stmt(w.insAlert), upPair: tx.Stmt(w.upPair),
		upEvalSym: tx.Stmt(w.upEvalSym), insCandle: tx.Stmt(w.insCandle),
	}
}

// Pair states, saved in pair_state.state.
const (
	PairNever = iota
	PairFalse
	PairTrue
)

// PairState reads one (rule, symbol) state inside the transaction, for writers
// that do not keep it in memory.
func (t *Tx) PairState(ruleID int64, symbol string) (state, fireCount int, err error) {
	err = t.tx.QueryRow(`SELECT state, fire_count FROM pair_state WHERE rule_id = ? AND symbol = ?`,
		ruleID, symbol).Scan(&state, &fireCount)
	if errors.Is(err, sql.ErrNoRows) {
		return PairNever, 0, nil
	}
	return state, fireCount, err
}

// MarkNews records that a press release was handled for a rule and symbol. It
// reports whether this is the first time.
func (t *Tx) MarkNews(ruleID int64, symbol, newsID string) (bool, error) {
	res, err := t.tx.Exec(`INSERT INTO news_seen(rule_id, symbol, news_id) VALUES(?, ?, ?) ON CONFLICT DO NOTHING`,
		ruleID, symbol, newsID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// Times are an alert's moments, in microseconds. detected_at is Tx.Now.
type Times struct {
	Triggered int64 // what the API reports as triggered_at
	Source    int64 // the tick's own timestamp
	Received  int64 // when the tick reached the engine
}

// InsertAlert saves one alert if its rule is still active. It reports whether
// a row was written.
func (t *Tx) InsertAlert(ruleID int64, symbol string, fireNo int, at Times, values string) (bool, error) {
	res, err := t.stmts.insAlert.Exec(symbol, fireNo, at.Triggered, t.Now, values, at.Source, at.Received, ruleID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// UpsertPair saves one (rule, symbol) state.
func (t *Tx) UpsertPair(ruleID int64, symbol string, state, fireCount int) error {
	_, err := t.stmts.upPair.Exec(ruleID, symbol, state, fireCount)
	return err
}

// UpsertEvalSymbol saves the restart state of one EVAL: symbol.
func (t *Tx) UpsertEvalSymbol(symbol string, lastTS int64, lastPrice float64, prevValid bool, openCandles string) error {
	_, err := t.stmts.upEvalSym.Exec(symbol, lastTS, lastPrice, prevValid, openCandles)
	return err
}

// InsertCandle saves one closed EVAL: candle.
func (t *Tx) InsertCandle(symbol, interval string, start int64, closePrice float64) error {
	_, err := t.stmts.insCandle.Exec(symbol, interval, start, closePrice)
	return err
}
