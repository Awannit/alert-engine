package rule

import (
	"context"
	"fmt"
	"sync"

	"github.com/Awannit/alert-engine/app/store"
)

// Service creates, lists and deletes rules. The database is the record; the
// in-memory index is updated only after the database commit.
type Service struct {
	db      *store.Store
	repo    *Repository
	index   *Index
	maxLive int
	capMu   sync.Mutex // serialises creates that add new live symbols
}

// NewService wires a rule service.
func NewService(db *store.Store, index *Index, maxLive int) *Service {
	return &Service{db: db, repo: NewRepository(db), index: index, maxLive: maxLive}
}

// Load reads active rules into the index at start-up.
func (s *Service) Load(ctx context.Context) (int, error) {
	rules, err := s.repo.LoadActive(ctx)
	if err != nil {
		return 0, err
	}
	for _, r := range rules {
		s.index.Add(r)
	}
	return len(rules), nil
}

// Create validates and saves a rule. Validation errors are *ValidationError.
func (s *Service) Create(userID string, body []byte) (*Rule, error) {
	r, err := Parse(body)
	if err != nil {
		return nil, err
	}
	r.UserID = userID
	if fresh, _ := s.index.NewLiveSymbols(r); len(fresh) > 0 {
		s.capMu.Lock()
		defer s.capMu.Unlock()
		if fresh, inUse := s.index.NewLiveSymbols(r); inUse+len(fresh) > s.maxLive {
			return nil, &ValidationError{Msg: fmt.Sprintf(
				"symbols: the live stream is limited to %d symbols and %d are in use by other rules; %d more would be needed",
				s.maxLive, inUse, len(fresh))}
		}
	}
	if err := s.db.Write(func(tx *store.Tx) error { return s.repo.Insert(tx, r) }); err != nil {
		return nil, err
	}
	s.index.Add(r)
	return r, nil
}

// Get returns a user's rule.
func (s *Service) Get(userID string, id int64) (*Rule, bool) {
	r, ok := s.index.Get(id)
	if !ok || r.UserID != userID {
		return nil, false
	}
	return r, true
}

// List returns a user's active rules.
func (s *Service) List(userID string) []*Rule { return s.index.ForUser(userID) }

// Delete removes a user's rule. After it returns, the rule raises no alert:
// alerts are only inserted while the rule row is still active.
func (s *Service) Delete(userID string, id int64) (bool, error) {
	r, ok := s.Get(userID, id)
	if !ok {
		return false, nil
	}
	if err := s.db.Write(func(tx *store.Tx) error { return s.repo.MarkDeleted(tx, id) }); err != nil {
		return false, err
	}
	s.index.Remove(r)
	return true, nil
}
