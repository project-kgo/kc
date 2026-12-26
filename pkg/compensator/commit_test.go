package compensator

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jmoiron/sqlx"
)

// commitDriver 只支持开启事务，并让提交返回预设的错误。
type commitDriver struct {
	commitErr error
	commits   int
}

func (d *commitDriver) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *commitDriver) Driver() driver.Driver                        { return nil }
func (d *commitDriver) Prepare(string) (driver.Stmt, error)          { return nil, errors.ErrUnsupported }
func (d *commitDriver) Close() error                                 { return nil }
func (d *commitDriver) Begin() (driver.Tx, error)                    { return d, nil }
func (d *commitDriver) Rollback() error                              { return nil }
func (d *commitDriver) Commit() error {
	d.commits++
	return d.commitErr
}

func newCommitTestCompensator(t *testing.T, commitErr error) (*Compensator, *commitDriver) {
	t.Helper()
	conn := &commitDriver{commitErr: commitErr}
	db := sqlx.NewDb(sql.OpenDB(conn), "pgx")
	t.Cleanup(func() { db.Close() })
	return &Compensator{db: db, store: newFakeStorage(), wake: make(chan struct{}, 1)}, conn
}

func TestTransactionCommitOutcome(t *testing.T) {
	pgError := func(severity, code string) error {
		return fmt.Errorf("commit: %w", &pgconn.PgError{Severity: severity, Code: code})
	}
	for _, tc := range []struct {
		name    string
		err     error
		unknown bool
	}{
		{"connection lost", io.ErrUnexpectedEOF, true},
		{"timeout", context.DeadlineExceeded, true},
		{"canceled", context.Canceled, true},
		{"fatal shutdown", pgError("FATAL", "57P01"), true},
		{"pooler lost server", pgError("ERROR", "08P01"), true},
		{"resolution unknown", pgError("ERROR", "08007"), true},
		{"completion unknown", pgError("ERROR", "40003"), true},
		{"localized fatal", &pgconn.PgError{Severity: "致命错误", SeverityUnlocalized: "FATAL", Code: "57P01"}, true},
		{"deferred constraint", pgError("ERROR", "23503"), false},
		{"localized constraint", &pgconn.PgError{Severity: "错误", SeverityUnlocalized: "ERROR", Code: "23503"}, false},
		{"serialization failure", pgError("ERROR", "40001"), false},
		{"server rolled back", pgx.ErrTxCommitRollback, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := newCommitTestCompensator(t, tc.err)
			err := c.Transaction(t.Context(), func(*Tx) error { return nil })
			if !errors.Is(err, tc.err) || errors.Is(err, ErrCommitUnknown) != tc.unknown {
				t.Fatalf("err = %v, want unknown = %v", err, tc.unknown)
			}
		})
	}
}

func TestTransactionCanceledBeforeCommitIsNotUnknown(t *testing.T) {
	c, conn := newCommitTestCompensator(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	err := c.Transaction(ctx, func(*Tx) error { cancel(); return nil })
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrCommitUnknown) || conn.commits != 0 {
		t.Fatalf("err = %v, commits = %d", err, conn.commits)
	}
}
