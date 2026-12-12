package rule

import (
	"slices"
	"sync"
)

// Index keeps every active rule in memory. A tick looks up only the rules of
// its own symbol. The per-symbol slices are never modified after they are
// published (they are replaced instead), so a reader can keep using a slice
// after releasing the lock.
type Index struct {
	mu     sync.RWMutex
	byID   map[int64]*Rule
	bySym  map[string][]*Rule // stream rules only
	byUser map[string][]*Rule
	demand map[string]int // live (non-EVAL) symbol -> number of stream rules
	notify func()         // called after demand changes
	daily  func(*Rule)    // called after a daily or news rule is added
}

// NewIndex returns an empty index.
func NewIndex() *Index {
	return &Index{
		byID: map[int64]*Rule{}, bySym: map[string][]*Rule{},
		byUser: map[string][]*Rule{}, demand: map[string]int{},
		notify: func() {}, daily: func(*Rule) {},
	}
}

// OnDemandChange registers a function called whenever live demand changes.
func (x *Index) OnDemandChange(fn func()) {
	x.mu.Lock()
	x.notify = fn
	x.mu.Unlock()
}

// OnDailyRule registers a function called for every daily or news rule added.
// It must not block.
func (x *Index) OnDailyRule(fn func(*Rule)) {
	x.mu.Lock()
	x.daily = fn
	x.mu.Unlock()
}

// Daily returns the daily and news rules, the ones ticks do not run.
func (x *Index) Daily() []*Rule {
	x.mu.RLock()
	defer x.mu.RUnlock()
	var out []*Rule
	for _, r := range x.byID {
		if r.Daily {
			out = append(out, r)
		}
	}
	return out
}

// ForSymbol returns the stream rules for a symbol. Do not modify the slice.
func (x *Index) ForSymbol(sym string) []*Rule {
	x.mu.RLock()
	defer x.mu.RUnlock()
	return x.bySym[sym]
}

// Get returns an active rule by ID.
func (x *Index) Get(id int64) (*Rule, bool) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	r, ok := x.byID[id]
	return r, ok
}

// ForUser returns a user's active rules, oldest first.
func (x *Index) ForUser(user string) []*Rule {
	x.mu.RLock()
	defer x.mu.RUnlock()
	return slices.Clone(x.byUser[user])
}

// Demand returns a copy of the live symbols with active stream rules.
func (x *Index) Demand() map[string]int {
	x.mu.RLock()
	defer x.mu.RUnlock()
	out := make(map[string]int, len(x.demand))
	for k, v := range x.demand {
		out[k] = v
	}
	return out
}

// NewLiveSymbols returns the live symbols of r that have no demand yet, and
// the number of live symbols that currently have demand.
func (x *Index) NewLiveSymbols(r *Rule) (fresh []string, inUse int) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	if !r.Daily {
		for _, s := range r.Symbols {
			if !IsEval(s) && x.demand[s] == 0 {
				fresh = append(fresh, s)
			}
		}
	}
	return fresh, len(x.demand)
}

// Add publishes a rule.
func (x *Index) Add(r *Rule) {
	x.mu.Lock()
	changed := false
	x.byID[r.ID] = r
	x.byUser[r.UserID] = append(slices.Clone(x.byUser[r.UserID]), r)
	if !r.Daily {
		for _, s := range r.Symbols {
			x.bySym[s] = append(slices.Clone(x.bySym[s]), r)
			if !IsEval(s) {
				x.demand[s]++
				changed = true
			}
		}
	}
	notify, daily := x.notify, x.daily
	x.mu.Unlock()
	if changed {
		notify()
	}
	if r.Daily {
		daily(r)
	}
}

// Remove unpublishes a rule.
func (x *Index) Remove(r *Rule) {
	x.mu.Lock()
	if _, ok := x.byID[r.ID]; !ok { // already removed by a concurrent delete
		x.mu.Unlock()
		return
	}
	changed := false
	delete(x.byID, r.ID)
	x.byUser[r.UserID] = without(x.byUser[r.UserID], r.ID)
	if len(x.byUser[r.UserID]) == 0 {
		delete(x.byUser, r.UserID)
	}
	if !r.Daily {
		for _, s := range r.Symbols {
			x.bySym[s] = without(x.bySym[s], r.ID)
			if len(x.bySym[s]) == 0 {
				delete(x.bySym, s)
			}
			if !IsEval(s) {
				if x.demand[s]--; x.demand[s] <= 0 {
					delete(x.demand, s)
				}
				changed = true
			}
		}
	}
	notify := x.notify
	x.mu.Unlock()
	if changed {
		notify()
	}
}

// Count returns the number of active rules.
func (x *Index) Count() int {
	x.mu.RLock()
	defer x.mu.RUnlock()
	return len(x.byID)
}

func without(rs []*Rule, id int64) []*Rule {
	out := make([]*Rule, 0, len(rs))
	for _, r := range rs {
		if r.ID != id {
			out = append(out, r)
		}
	}
	return out
}
