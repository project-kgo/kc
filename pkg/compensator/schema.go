package compensator

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// 新建任务表时采用的存储参数：按绝对死元组数触发 autovacuum 并降低节流，
// 使 DELETE 产生的死元组被及时回收，堆页和索引页的空闲空间被后续 INSERT 复用。
// 这些阈值假设未完成任务数有限；如果用 RunAt 长期保留大量远期任务，
// 运维应改成“绝对阈值 + 比例”的混合触发（见 README 的参数评估）。
// 已存在的表不会被覆盖，运维可通过 ALTER TABLE 按实际吞吐调整。
const taskTableOptions = `fillfactor = 90,
  autovacuum_vacuum_scale_factor = 0,
  autovacuum_vacuum_threshold = 2000,
  autovacuum_vacuum_insert_scale_factor = 0,
  autovacuum_vacuum_insert_threshold = 10000,
  autovacuum_analyze_scale_factor = 0.02,
  autovacuum_vacuum_cost_delay = 1,
  toast.autovacuum_vacuum_scale_factor = 0,
  toast.autovacuum_vacuum_threshold = 2000`

var taskColumns = map[string]string{
	"id": "uuid", "task_type": "text", "payload": "text", "status": "smallint",
	"attempts": "integer", "next_run_at": "timestamp with time zone", "first_run_at": "timestamp with time zone",
	"max_retry_duration_ms": "bigint", "lease_token": "bigint", "last_error": "text",
	"created_at": "timestamp with time zone", "updated_at": "timestamp with time zone",
	"completed_at": "timestamp with time zone",
}

func quoteIdent(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// ensureSchema 在事务级 advisory lock 下建表并校验，多节点并发启动时串行执行。
func (s *pgStorage) ensureSchema(ctx context.Context) error {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	schema := s.config.Schema
	if schema == "" {
		var name sql.NullString
		if err = tx.QueryRowContext(ctx, "SELECT current_schema()").Scan(&name); err != nil {
			return err
		}
		if !name.Valid || name.String == "" {
			return fmt.Errorf("%w: current schema is empty", ErrInvalidConfig)
		}
		schema = name.String
	}
	s.setNames(schema)
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "compensator:"+schema+"."+s.taskName); err != nil {
		return err
	}
	// 即使索引已经存在，CREATE INDEX IF NOT EXISTS 也会申请与业务写入冲突的表锁。
	// 在 advisory lock 内检查，滚动发布时只对确实缺失的对象执行 DDL。
	var exists [3]bool
	qualified := quoteIdent(schema) + "."
	if err = tx.QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL,
  to_regclass($2) IS NOT NULL, to_regclass($3) IS NOT NULL`, s.tasks,
		qualified+quoteIdent(s.taskName+"_due_idx"), qualified+quoteIdent(s.taskName+"_done_idx")).
		Scan(&exists[0], &exists[1], &exists[2]); err != nil {
		return err
	}
	statements := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
  id uuid PRIMARY KEY,
  task_type text NOT NULL,
  payload text NOT NULL,
  status smallint NOT NULL,
  attempts integer NOT NULL,
  next_run_at timestamptz NOT NULL,
  first_run_at timestamptz,
  max_retry_duration_ms bigint NOT NULL DEFAULT 0,
  lease_token bigint NOT NULL DEFAULT 0,
  last_error text NOT NULL DEFAULT '',
  created_at timestamptz NOT NULL,
  updated_at timestamptz NOT NULL,
  completed_at timestamptz
) WITH (%s)`, s.tasks, taskTableOptions),
		// 待执行索引只覆盖未完成任务，执行完成的任务移出索引，远期任务仍占用索引空间。
		fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (next_run_at) WHERE status < 2",
			quoteIdent(s.taskName+"_due_idx"), s.tasks),
		// 清理索引只覆盖终态任务。
		fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (status, completed_at) WHERE status >= 2",
			quoteIdent(s.taskName+"_done_idx"), s.tasks),
	}
	for i, statement := range statements {
		if exists[i] {
			continue
		}
		if _, err = tx.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	if err = validateColumns(ctx, tx, schema, s.taskName, taskColumns); err != nil {
		return err
	}
	// 同名索引可能定义不匹配，或者是并发建索引中断后留下的无效索引。
	var primary, due, done bool
	if err = tx.QueryRowContext(ctx, `WITH indexes AS (
  SELECT c.relname, i.indisprimary, i.indnkeyatts, a.attname AS first_key, b.attname AS second_key,
    translate(pg_get_expr(i.indpred, i.indrelid, true), ' ()"', '') AS predicate
  FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
  JOIN pg_am am ON am.oid = c.relam
  JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
  LEFT JOIN pg_attribute b ON b.attrelid = i.indrelid AND b.attnum = i.indkey[1]
  WHERE i.indrelid = $1::regclass AND i.indisvalid AND i.indisready AND am.amname = 'btree'
)
SELECT count(*) FILTER (WHERE indisprimary AND indnkeyatts = 1 AND first_key = 'id') = 1,
  count(*) FILTER (WHERE relname = $2 AND indnkeyatts = 1 AND first_key = 'next_run_at'
    AND predicate IN ('status<2', 'status<2::smallint')) = 1,
  count(*) FILTER (WHERE relname = $3 AND indnkeyatts = 2 AND first_key = 'status' AND second_key = 'completed_at'
    AND predicate IN ('status>=2', 'status>=2::smallint')) = 1
FROM indexes`, s.tasks, s.taskName+"_due_idx", s.taskName+"_done_idx").Scan(&primary, &due, &done); err != nil {
		return err
	}
	if !primary || !due || !done {
		return fmt.Errorf("%w: table %s required indexes missing or incompatible (primary=%t, due=%t, done=%t)",
			ErrInvalidConfig, s.taskName, primary, due, done)
	}
	return tx.Commit()
}

type columnQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func validateColumns(ctx context.Context, q columnQuerier, schema, table string, want map[string]string) error {
	rows, err := q.QueryContext(ctx, "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2", schema, table)
	if err != nil {
		return err
	}
	defer rows.Close()
	found := make(map[string]string, len(want))
	for rows.Next() {
		var name, kind string
		if err = rows.Scan(&name, &kind); err != nil {
			return err
		}
		found[name] = kind
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for name, kind := range want {
		if found[name] != kind {
			return fmt.Errorf("%w: table %s column %s must be %s, got %q", ErrInvalidConfig, table, name, kind, found[name])
		}
	}
	return nil
}
