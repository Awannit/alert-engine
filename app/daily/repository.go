package daily

import (
	"context"
	"database/sql"
	"errors"

	"github.com/Awannit/alert-engine/app/store"
)

// Repository saves what daily and news rules decided. Each decision and its
// alert are one transaction, so a restart can neither lose nor repeat one.
type Repository struct{ db *store.Store }

// NewRepository returns a repository on the store.
func NewRepository(db *store.Store) *Repository { return &Repository{db: db} }

// State returns the saved state of a (rule, symbol) pair.
func (p *Repository) State(ctx context.Context, ruleID int64, symbol string) (int, error) {
	var state int
	err := p.db.Read().QueryRowContext(ctx, `SELECT state FROM pair_state WHERE rule_id = ? AND symbol = ?`,
		ruleID, symbol).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) {
		return store.PairNever, nil
	}
	return state, err
}

// Seen reports whether a press release was already handled.
func (p *Repository) Seen(ctx context.Context, ruleID int64, symbol, newsID string) (bool, error) {
	var one int
	err := p.db.Read().QueryRowContext(ctx, `SELECT 1 FROM news_seen WHERE rule_id = ? AND symbol = ? AND news_id = ?`,
		ruleID, symbol, newsID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// Transition saves a new state and, when the pair becomes true, its alert. It
// reports whether an alert was written.
func (p *Repository) Transition(ruleID int64, symbol string, state int, at store.Times, values string) (bool, error) {
	fired := false
	err := p.db.Write(func(tx *store.Tx) error {
		was, fires, err := tx.PairState(ruleID, symbol)
		if err != nil || was == state {
			return err
		}
		if state == store.PairTrue {
			fires++
			if fired, err = tx.InsertAlert(ruleID, symbol, fires, at, values); err != nil {
				return err
			}
		}
		return tx.UpsertPair(ruleID, symbol, state, fires)
	})
	return fired && err == nil, err
}

// Announce writes the one alert of a press release. It reports whether an
// alert was written.
func (p *Repository) Announce(ruleID int64, symbol, newsID string, at store.Times, values string) (bool, error) {
	fired := false
	err := p.db.Write(func(tx *store.Tx) error {
		first, err := tx.MarkNews(ruleID, symbol, newsID)
		if err != nil || !first {
			return err
		}
		state, fires, err := tx.PairState(ruleID, symbol)
		if err != nil {
			return err
		}
		fires++
		if fired, err = tx.InsertAlert(ruleID, symbol, fires, at, values); err != nil {
			return err
		}
		return tx.UpsertPair(ruleID, symbol, state, fires)
	})
	return fired && err == nil, err
}
