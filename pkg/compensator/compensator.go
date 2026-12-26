package compensator

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math"
	mathrand "math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jmoiron/sqlx"
	"github.com/project-kgo/kc/pkg/resource"
)

// Compensator 是并发安全的本地任务补偿组件，不持有数据库连接池的生命周期。
type Compensator struct {
	db       *sqlx.DB
	store    storage
	config   resolvedConfig
	handlers atomic.Pointer[registry] // 写时复制，Register 替换整份快照，读取无锁

	ctx        context.Context
	cancel     context.CancelFunc
	mu         sync.Mutex
	closed     bool
	closeOnce  sync.Once
	operations sync.WaitGroup
	background sync.WaitGroup

	slots   chan struct{} // worker 容量：已领取（排队或执行中）的任务各占一个
	jobs    chan claimed
	wake    chan struct{}
	backlog atomic.Bool // 上一轮领取满批，worker 空闲时需要立即再扫
}

// registry 是回调的不可变快照；types 与 handlers 的键一致，供领取语句过滤类型。
type registry struct {
	handlers map[string]Handler
	types    []string
}

func (r *registry) get(taskType string) Handler {
	if r == nil {
		return nil
	}
	return r.handlers[taskType]
}

// with 校验并返回追加了一组回调的新快照，不修改 r。
func (r *registry) with(handlers map[string]Handler) (*registry, error) {
	next := &registry{handlers: make(map[string]Handler, len(handlers))}
	if r != nil {
		maps.Copy(next.handlers, r.handlers)
		next.types = slices.Clone(r.types)
	}
	for name, handler := range handlers {
		if err := validateType(name); err != nil {
			return nil, fmt.Errorf("invalid handler type %q", name)
		}
		if handler == nil {
			return nil, fmt.Errorf("handler %q is nil", name)
		}
		if _, dup := next.handlers[name]; dup {
			return nil, fmt.Errorf("handler %q already registered", name)
		}
		next.handlers[name] = handler
		next.types = append(next.types, name)
	}
	return next, nil
}

// New 自动建表并校验表结构；未关闭后台时启动 worker。
// handlers 可为空，之后用 Register 补充；ctx 只用于初始化，组件生命周期由 Close 控制。
func New(ctx context.Context, db *sqlx.DB, config Config, handlers map[string]Handler) (*Compensator, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: context is nil", ErrInvalidConfig)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c, err := resolveConfig(config)
	if err != nil {
		return nil, err
	}
	reg, err := (*registry)(nil).with(handlers)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	store, err := newPGStorage(db, c)
	if err != nil {
		return nil, err
	}
	if err = store.ensureSchema(ctx); err != nil {
		return nil, fmt.Errorf("compensator: initialize schema: %w", err)
	}
	return start(ctx, db, store, c, reg)
}

func start(ctx context.Context, db *sqlx.DB, store storage, c resolvedConfig, handlers *registry) (*Compensator, error) {
	lifecycle, cancel := context.WithCancel(context.WithoutCancel(ctx))
	comp := &Compensator{
		db: db, store: store, config: c, ctx: lifecycle, cancel: cancel,
		slots: make(chan struct{}, c.WorkerCount), jobs: make(chan claimed, c.WorkerCount), wake: make(chan struct{}, 1),
	}
	comp.handlers.Store(handlers)
	if c.DisableWorker {
		return comp, nil
	}
	comp.background.Add(c.WorkerCount + 2)
	for range c.WorkerCount {
		go comp.worker()
	}
	go comp.scanLoop()
	go comp.cleanupLoop()
	return comp, nil
}

// NewFromResource 从 resource 中获取指定名称的 *sqlx.DB 并创建组件。
func NewFromResource(ctx context.Context, name string, config Config, handlers map[string]Handler) (*Compensator, error) {
	if strings.TrimSpace(name) == "" {
		return nil, fmt.Errorf("%w: resource name is empty", ErrInvalidConfig)
	}
	db, ok := resource.Get[*sqlx.DB](name)
	if !ok || db == nil {
		return nil, fmt.Errorf("%w: %q", ErrResourceNotFound, name)
	}
	return New(ctx, db, config, handlers)
}

// Register 在组件运行期间注册一个任务类型的回调，注册后本节点立即开始领取该类型的任务，
// 也可以用它登记该类型的新任务。同一类型只能注册一次，已注册时返回 ErrInvalidArgument。
func (c *Compensator) Register(taskType string, handler Handler) error {
	return c.RegisterAll(map[string]Handler{taskType: handler})
}

// RegisterAll 原子地注册一组回调：任一类型无效或已注册时全部不生效。
func (c *Compensator) RegisterAll(handlers map[string]Handler) error {
	if c == nil {
		return ErrClosed
	}
	if len(handlers) == 0 {
		return fmt.Errorf("%w: handlers are empty", ErrInvalidArgument)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	next, err := c.handlers.Load().with(handlers)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}
	c.handlers.Store(next)
	c.notify() // 新类型可能已有积压任务，立即扫描一次
	return nil
}

// newToken 返回非零随机令牌；0 表示任务未被任何执行者持有。
func newToken() int64 { return mathrand.Int64N(math.MaxInt64) + 1 }

// begin 把公开调用纳入关闭屏障：Close 会等待已开始的调用结束。
func (c *Compensator) begin(ctx context.Context) (func(), error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: context is nil", ErrInvalidArgument)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c == nil {
		return nil, ErrClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	c.operations.Add(1)
	return c.operations.Done, nil
}

// prepare 校验新任务并补齐 ID。业务可预先指定 ID，否则生成时间有序的 UUIDv7。
func (c *Compensator) prepare(task Task) (Task, error) {
	if err := validateType(task.Type); err != nil {
		return Task{}, err
	}
	if c.handlers.Load().get(task.Type) == nil {
		return Task{}, fmt.Errorf("%w: %q", ErrNoHandler, task.Type)
	}
	if !validText(task.Payload) {
		return Task{}, fmt.Errorf("%w: payload must be UTF-8 without NUL", ErrInvalidArgument)
	}
	if task.Attempt != 0 {
		return Task{}, fmt.Errorf("%w: new task must not set attempt", ErrInvalidArgument)
	}
	// 库中按毫秒保存；允许 0（不限制），但拒绝负数和非零的亚毫秒值，避免被截断后语义变化。
	if task.MaxRetryDuration < 0 || (task.MaxRetryDuration > 0 && task.MaxRetryDuration < time.Millisecond) {
		return Task{}, fmt.Errorf("%w: max retry duration must be 0 or at least 1ms", ErrInvalidArgument)
	}
	// timestamptz 能表示更宽的范围，但 RFC3339 只覆盖公元 1..9999 年；
	// 按 UTC 判断并在这里拒绝，避免非法时间拖到 INSERT 时才以数据库错误让整个业务事务回滚。
	if runAt := task.RunAt.UTC(); !task.RunAt.IsZero() && (runAt.Year() < 1 || runAt.Year() > 9999) {
		return Task{}, fmt.Errorf("%w: run at must be between years 1 and 9999", ErrInvalidArgument)
	}
	if task.ID == uuid.Nil {
		id, err := uuid.NewV7()
		if err != nil {
			return Task{}, fmt.Errorf("compensator: generate ID: %w", err)
		}
		task.ID = id
	}
	return task, nil
}

// Tx 仅在 Transaction 回调期间有效，不得手动提交或回滚 SQLTx。
type Tx struct {
	c      *Compensator
	tx     *sqlx.Tx
	mu     sync.Mutex
	tasks  []Task
	ids    map[uuid.UUID]struct{}
	err    error
	closed bool
}

// SQLTx 返回业务事务，DAO 可直接复用。
func (t *Tx) SQLTx() *sqlx.Tx { return t.tx }

// Add 登记任务并返回任务 ID，任务在业务回调返回后随事务一起写入。
// 设置 Task.RunAt 可指定首次执行时间，Task.MaxRetryDuration 可限制该任务的重试总时长。
// 返回错误时整个事务不会提交，即使业务忽略了该错误。
func (t *Tx) Add(ctx context.Context, task Task) (uuid.UUID, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return uuid.Nil, fmt.Errorf("%w: transaction callback has finished", ErrInvalidArgument)
	}
	if t.err != nil {
		return uuid.Nil, t.err
	}
	if ctx == nil {
		t.err = fmt.Errorf("%w: context is nil", ErrInvalidArgument)
		return uuid.Nil, t.err
	}
	task, err := t.c.prepare(task)
	if err == nil {
		err = ctx.Err()
	}
	if _, dup := t.ids[task.ID]; err == nil && dup {
		// 提前拒绝，避免提交前才因主键冲突回滚整个业务事务。
		err = fmt.Errorf("%w: duplicate task ID %s", ErrInvalidArgument, task.ID)
	}
	if err != nil {
		t.err = err
		return uuid.Nil, err
	}
	if t.ids == nil {
		t.ids = make(map[uuid.UUID]struct{})
	}
	t.ids[task.ID] = struct{}{}
	t.tasks = append(t.tasks, task)
	return task.ID, nil
}

// close 使 Tx 失效，返回登记的任务和第一个 Add 错误。
func (t *Tx) close() ([]Task, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	return t.tasks, t.err
}

// Transaction 在一个事务中执行业务回调，并在同一事务内写入登记的任务。提交后有立即可执行
// 的任务时唤醒本节点扫描；没有空闲 worker 时由后续扫描领取。
// 登记的任务可设置 Task.RunAt 指定首次执行时间，未到期前不会被领取。
//
// 返回 ErrCommitUnknown 时业务数据和任务可能已经生效，不能当作失败直接执行反向操作；
// 其他 error 表示业务失败、登记失败或提交失败，此时没有任何任务生效。
func (c *Compensator) Transaction(ctx context.Context, fn func(tx *Tx) error) error {
	done, err := c.begin(ctx)
	if err != nil {
		return err
	}
	defer done()
	if fn == nil {
		return fmt.Errorf("%w: transaction function is nil", ErrInvalidArgument)
	}
	sqlTx, err := c.db.BeginTxx(ctx, nil)
	if err != nil {
		return fmt.Errorf("compensator: begin transaction: %w", err)
	}
	defer sqlTx.Rollback()
	bound := &Tx{c: c, tx: sqlTx}
	defer bound.close()
	err = fn(bound)
	tasks, addErr := bound.close()
	if err != nil {
		return err
	}
	if addErr != nil {
		return addErr
	}
	if len(tasks) > 0 {
		if err = c.store.insert(ctx, sqlTx, tasks); err != nil {
			return fmt.Errorf("compensator: insert tasks: %w", err)
		}
	}
	if err = ctx.Err(); err != nil {
		return fmt.Errorf("compensator: commit transaction: %w", err)
	}
	if err = sqlTx.Commit(); err != nil {
		if commitRejected(err) {
			return fmt.Errorf("compensator: commit transaction: %w", err)
		}
		return fmt.Errorf("%w: %w", ErrCommitUnknown, err)
	}
	if len(tasks) > 0 && !c.config.DisableWorker {
		// 本机时间只用于跳过纯远期任务的空唤醒，是否到期仍由数据库判断。
		now := time.Now()
		for _, task := range tasks {
			if task.RunAt.IsZero() || !task.RunAt.After(now) {
				c.notify()
				break
			}
		}
	}
	return nil
}

// commitRejected 判断提交错误是否足以证明事务没有生效；无法证明时返回 false。
func commitRejected(err error) bool {
	if errors.Is(err, pgx.ErrTxCommitRollback) || errors.Is(err, sql.ErrTxDone) || pgconn.SafeToRetry(err) {
		return true
	}
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return false
	}
	severity := pgErr.SeverityUnlocalized
	if severity == "" {
		severity = pgErr.Severity
	}
	// 只有 ERROR 说明会话仍在并已回滚；FATAL、PANIC 可能发生在提交落盘之后。
	// 08 类是连接异常，PgBouncer 与数据库断连时也返回该类错误；40003 是语句完成情况未知。
	return severity == "ERROR" && !strings.HasPrefix(pgErr.Code, "08") && pgErr.Code != "40003"
}

// AddTx 把任务写入调用方已有的事务并返回任务 ID。提交后任务由任一节点周期扫描领取。
// 设置 Task.RunAt 可指定首次执行时间，Task.MaxRetryDuration 可限制重试总时长。
// tx 必须属于创建组件时使用的同一数据库。
func (c *Compensator) AddTx(ctx context.Context, tx *sqlx.Tx, task Task) (uuid.UUID, error) {
	done, err := c.begin(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	defer done()
	if tx == nil {
		return uuid.Nil, fmt.Errorf("%w: transaction is nil", ErrInvalidArgument)
	}
	if task, err = c.prepare(task); err != nil {
		return uuid.Nil, err
	}
	if err = c.store.insert(ctx, tx, []Task{task}); err != nil {
		return uuid.Nil, fmt.Errorf("compensator: insert task: %w", err)
	}
	return task.ID, nil
}

// AddBatchTx 把一批任务用一条 INSERT 写入已有业务事务，按输入顺序返回 ID。
// 不修改输入，不提交事务，也不唤醒扫描。空批次不写库，任一任务无效时整批不写入。
// tx 与 AddTx 一样，必须属于创建组件时使用的同一数据库。
func (c *Compensator) AddBatchTx(ctx context.Context, tx *sqlx.Tx, tasks []Task) ([]uuid.UUID, error) {
	done, err := c.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	if tx == nil {
		return nil, fmt.Errorf("%w: transaction is nil", ErrInvalidArgument)
	}
	if len(tasks) == 0 {
		return nil, nil
	}
	// 复用 Tx.Add 的校验及批内去重，避免参数错误让调用方的事务进入失败状态。
	batch := Tx{c: c, tx: tx, tasks: make([]Task, 0, len(tasks)), ids: make(map[uuid.UUID]struct{}, len(tasks))}
	ids := make([]uuid.UUID, len(tasks))
	for i, task := range tasks {
		if ids[i], err = batch.Add(ctx, task); err != nil {
			return nil, fmt.Errorf("compensator: task[%d]: %w", i, err)
		}
	}
	if err = c.store.insert(ctx, tx, batch.tasks); err != nil {
		return nil, fmt.Errorf("compensator: insert tasks: %w", err)
	}
	return ids, nil
}

// Get 查询任务当前状态，状态是观察时刻的快照。
// 默认成功即删，ErrNotFound 也可能表示任务已完成并删除。
func (c *Compensator) Get(ctx context.Context, id uuid.UUID) (Record, error) {
	done, err := c.begin(ctx)
	if err != nil {
		return Record{}, err
	}
	defer done()
	opCtx, cancel := context.WithTimeout(ctx, c.config.OperationTimeout)
	defer cancel()
	return c.store.get(opCtx, id)
}

// Retry 把失败任务重置为待执行并清零执行次数，任务 ID 不变。
func (c *Compensator) Retry(ctx context.Context, id uuid.UUID) error {
	done, err := c.begin(ctx)
	if err != nil {
		return err
	}
	defer done()
	opCtx, cancel := context.WithTimeout(ctx, c.config.OperationTimeout)
	defer cancel()
	if err = c.store.retry(opCtx, id); err != nil {
		return err
	}
	c.notify()
	return nil
}

// Close 停止领取新任务，取消执行中的回调并归还尚未完成的任务，等待已开始的公开调用结束。
// 可重复调用，不会关闭传入的连接池。
func (c *Compensator) Close() error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		c.cancel()
		c.background.Wait()
		c.operations.Wait()
	})
	return nil
}

// notify 唤醒本节点的扫描循环，已有待处理的唤醒时直接返回。
func (c *Compensator) notify() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}
