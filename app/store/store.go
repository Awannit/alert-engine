// Package store owns the SQLite database: the schema, one writer goroutine
// that groups many small writes into one transaction, and a pool of readers.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/Awannit/alert-engine/app/metrics"

	_ "modernc.org/sqlite" // registers the "sqlite" driver
)

// ErrClosed is returned for writes after Close.
var ErrClosed = errors.New("store closed")

const maxBatch = 512

// Store is the database. Reads go to a pool; every write goes through one
// goroutine, so writes never compete for SQLite's single write lock.
type Store struct {
	read  *sql.DB
	write *sql.DB
	stmts writeStmts

	jobs chan *job
	done chan struct{}

	lastDetected int64 // owned by the writer goroutine

	Commit *metrics.Latency // time from BEGIN to COMMIT
	Wait   *metrics.Latency // time a job waits until its commit finishes
}

// Tx is the handle a write job gets. Now is the commit's detection time in
// microseconds; it never goes backwards, so alert polling cannot skip alerts.
type Tx struct {
	tx    *sql.Tx
	stmts writeStmts
	Now   int64
}

type job struct {
	fn    func(*Tx) error
	err   error
	start time.Time
	done  chan struct{}
}

// Open opens (or creates) the database file and starts the writer.
func Open(path string, syncFull bool) (*Store, error) {
	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create db dir: %w", err)
		}
	}
	sync := "NORMAL"
	if syncFull {
		sync = "FULL"
	}
	q := url.Values{}
	for _, p := range []string{
		"journal_mode(WAL)", "synchronous(" + sync + ")", "busy_timeout(5000)",
		"journal_size_limit(67108864)", "foreign_keys(OFF)",
	} {
		q.Add("_pragma", p)
	}
	wq := url.Values{}
	for k, v := range q {
		wq[k] = v
	}
	wq.Set("_txlock", "immediate")
	write, err := sql.Open("sqlite", "file:"+path+"?"+wq.Encode())
	if err != nil {
		return nil, err
	}
	write.SetMaxOpenConns(1)
	write.SetMaxIdleConns(1)
	write.SetConnMaxLifetime(0)
	if err := migrate(write); err != nil {
		_ = write.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	_ = os.Chmod(path, 0o600)
	q.Add("_pragma", "query_only(1)")
	read, err := sql.Open("sqlite", "file:"+path+"?"+q.Encode())
	if err != nil {
		_ = write.Close()
		return nil, err
	}
	read.SetMaxOpenConns(8)
	read.SetMaxIdleConns(8)
	s := &Store{
		read: read, write: write,
		jobs:   make(chan *job, 4096),
		done:   make(chan struct{}),
		Commit: metrics.NewLatency(4096),
		Wait:   metrics.NewLatency(4096),
	}
	if s.stmts, err = prepare(write); err != nil {
		_ = s.closeDBs()
		return nil, err
	}
	if err := write.QueryRow(`SELECT COALESCE(MAX(detected_at), 0) FROM alerts`).Scan(&s.lastDetected); err != nil {
		_ = s.closeDBs()
		return nil, err
	}
	go s.writer()
	return s, nil
}

// Read returns the reader pool. Keep reads short: a long read stops the WAL
// file from being recycled.
func (s *Store) Read() *sql.DB { return s.read }

// Write runs fn inside the next group transaction and returns once that
// transaction is durably committed (or failed). If fn returns an error, only
// its own changes are rolled back.
func (s *Store) Write(fn func(*Tx) error) (err error) {
	j := &job{fn: fn, start: time.Now(), done: make(chan struct{})}
	defer func() {
		if recover() != nil { // send on closed channel after Close
			err = ErrClosed
		}
	}()
	s.jobs <- j
	<-j.done
	s.Wait.Observe(time.Since(j.start))
	return j.err
}

// Close finishes queued writes and closes the database.
func (s *Store) Close() error {
	close(s.jobs)
	<-s.done
	return s.closeDBs()
}

func (s *Store) closeDBs() error {
	return errors.Join(s.read.Close(), s.write.Close())
}

func (s *Store) writer() {
	defer close(s.done)
	batch := make([]*job, 0, maxBatch)
	for first := range s.jobs {
		batch = append(batch[:0], first)
	fill:
		for len(batch) < maxBatch {
			select {
			case j, ok := <-s.jobs:
				if !ok {
					break fill
				}
				batch = append(batch, j)
			default:
				break fill
			}
		}
		s.runBatch(batch)
	}
}

func (s *Store) runBatch(batch []*job) {
	start := time.Now()
	finish := func(err error) {
		for _, j := range batch {
			if j.err == nil {
				j.err = err
			}
			close(j.done)
		}
	}
	tx, err := s.write.BeginTx(context.Background(), nil)
	if err != nil {
		finish(fmt.Errorf("begin: %w", err))
		return
	}
	now := max(time.Now().UnixMicro(), s.lastDetected)
	t := &Tx{tx: tx, stmts: s.stmts.in(tx), Now: now}
	for _, j := range batch {
		if _, err := tx.Exec(`SAVEPOINT job`); err != nil {
			j.err = err
			continue
		}
		jerr := runJob(j.fn, t)
		if jerr != nil {
			_, _ = tx.Exec(`ROLLBACK TO job`)
			j.err = jerr
		}
		if _, err := tx.Exec(`RELEASE job`); err != nil && j.err == nil {
			j.err = err
		}
	}
	if err := tx.Commit(); err != nil {
		finish(fmt.Errorf("commit: %w", err))
		return
	}
	s.lastDetected = now
	s.Commit.Observe(time.Since(start))
	finish(nil)
}

// runJob turns a panic inside one job into that job's error.
func runJob(fn func(*Tx) error, t *Tx) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("write job panicked: %v", r)
		}
	}()
	return fn(t)
}

// Exec runs one statement inside the job's transaction.
func (t *Tx) Exec(query string, args ...any) (sql.Result, error) {
	return t.tx.Exec(query, args...)
}
