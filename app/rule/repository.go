package rule

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/Awannit/alert-engine/app/store"
)

// Repository reads and writes rules in SQLite.
type Repository struct{ db *store.Store }

// NewRepository returns a repository on the store.
func NewRepository(db *store.Store) *Repository { return &Repository{db: db} }

// Insert saves a new rule inside a write job and sets its ID.
func (p *Repository) Insert(tx *store.Tx, r *Rule) error {
	syms, err := json.Marshal(r.Symbols)
	if err != nil {
		return err
	}
	res, err := tx.Exec(`INSERT INTO rules(user_id, name, symbols, condition, created_at) VALUES(?, ?, ?, ?, ?)`,
		r.UserID, r.Name, string(syms), string(r.Condition), tx.Now)
	if err != nil {
		return err
	}
	r.ID, err = res.LastInsertId()
	r.CreatedAt = tx.Now
	return err
}

// MarkDeleted soft-deletes a rule inside a write job.
func (p *Repository) MarkDeleted(tx *store.Tx, id int64) error {
	_, err := tx.Exec(`UPDATE rules SET deleted_at = ? WHERE rule_id = ? AND deleted_at IS NULL`, tx.Now, id)
	return err
}

// LoadActive reads every active rule, for start-up.
func (p *Repository) LoadActive(ctx context.Context) ([]*Rule, error) {
	rows, err := p.db.Read().QueryContext(ctx,
		`SELECT rule_id, user_id, name, symbols, condition, created_at FROM rules WHERE deleted_at IS NULL ORDER BY rule_id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []*Rule
	for rows.Next() {
		r := &Rule{}
		var syms, cond string
		if err := rows.Scan(&r.ID, &r.UserID, &r.Name, &syms, &cond, &r.CreatedAt); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(syms), &r.Symbols); err != nil {
			return nil, fmt.Errorf("rule %d symbols: %w", r.ID, err)
		}
		r.Condition = json.RawMessage(cond)
		if err := r.Hydrate(); err != nil {
			return nil, fmt.Errorf("rule %d condition: %w", r.ID, err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ErrNotFound is returned for unknown rules.
var ErrNotFound = sql.ErrNoRows
