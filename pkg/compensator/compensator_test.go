package compensator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

func TestResolveConfigDefaults(t *testing.T) {
	c, err := resolveConfig(Config{TableSuffix: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	if c.WorkerCount != 8 || c.BatchSize != 16 || c.ScanInterval != time.Second || c.retries != 10 ||
		c.HandlerTimeout != 30*time.Second || c.LeaseDuration != 40*time.Second || c.CleanupAfter != 5*time.Minute ||
		c.CleanupBatchSize != 1000 || c.OperationTimeout != 5*time.Second || c.Logger == nil ||
		!c.deleteOnSuccess || c.CleanupCatchUpInterval != time.Second || c.FailedRetention != 0 {
		t.Fatalf("unexpected defaults: %+v", c)
	}
	if c, err = resolveConfig(Config{TableSuffix: "x", MaxRetries: -1}); err != nil || c.retries != 0 {
		t.Fatalf("MaxRetries=-1 should disable retries: %v %d", err, c.retries)
	}
	c = testConfig(t, Config{OperationTimeout: 12 * time.Second, CleanupInterval: 100 * time.Millisecond})
	if c.LeaseDuration != 54*time.Second || c.CleanupCatchUpInterval != c.CleanupInterval {
		t.Fatalf("lease or catch-up interval: %+v", c)
	}
}

func TestDeleteOnSuccessOverride(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		setting := new(enabled)
		cfg := testConfig(t, Config{DeleteOnSuccess: setting})
		*setting = !enabled
		if cfg.deleteOnSuccess != enabled {
			t.Fatalf("DeleteOnSuccess = %t, want %t", cfg.deleteOnSuccess, enabled)
		}
	}
}

func TestResolveConfigRejectsInvalid(t *testing.T) {
	for name, c := range map[string]Config{
		"empty suffix":        {},
		"upper suffix":        {TableSuffix: "Orders"},
		"long suffix":         {TableSuffix: "a12345678901234567890123456789012345678901"},
		"unsafe schema":       {TableSuffix: "x", Schema: `a"b`},
		"negative workers":    {TableSuffix: "x", WorkerCount: -1},
		"negative interval":   {TableSuffix: "x", ScanInterval: -time.Second},
		"lease <= handler":    {TableSuffix: "x", HandlerTimeout: time.Second, LeaseDuration: time.Second},
		"backoff max < min":   {TableSuffix: "x", RetryBackoffMin: time.Minute, RetryBackoffMax: time.Second},
		"retries < -1":        {TableSuffix: "x", MaxRetries: -2},
		"negative failed ret": {TableSuffix: "x", FailedRetention: -1},
		"short failed ret":    {TableSuffix: "x", FailedRetention: time.Microsecond},
		"negative catch-up":   {TableSuffix: "x", CleanupCatchUpInterval: -time.Second},
		"lease truncated":     {TableSuffix: "x", HandlerTimeout: time.Second, LeaseDuration: time.Second + time.Nanosecond},
	} {
		if _, err := resolveConfig(c); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: expected ErrInvalidConfig, got %v", name, err)
		}
	}
}

func TestPostgresTextValidation(t *testing.T) {
	c := &Compensator{}
	handler := func(context.Context, *Task) error { return nil }
	if err := c.Register("t", handler); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"bad\x00text", "bad\xfftext"} {
		if err := c.Register(value, handler); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("invalid handler type %q: %v", value, err)
		}
		if _, err := c.prepare(Task{Type: "t", Payload: value}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("invalid payload %q: %v", value, err)
		}
		msg := errorText(errors.New(value + strings.Repeat("错", 2048)))
		if !validText(msg) || !strings.HasPrefix(msg, "bad�text") || len(msg) > 2048 {
			t.Fatalf("invalid error text: %q", msg)
		}
	}
}

func TestTaskPayloadRoundTrip(t *testing.T) {
	type event struct {
		OrderID int64  `json:"order_id"`
		Name    string `json:"name"`
	}
	task, err := NewTask("order.created", event{OrderID: 9223372036854775807, Name: "中文"})
	if err != nil {
		t.Fatal(err)
	}
	var got event
	if err = task.Decode(&got); err != nil || got.OrderID != 9223372036854775807 || got.Name != "中文" {
		t.Fatalf("decode = %+v, %v", got, err)
	}
	if _, err = NewTask(" ", 1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("blank type: %v", err)
	}
	if err = task.Decode(nil); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("nil destination: %v", err)
	}
}

func TestBackoffBounds(t *testing.T) {
	c := &Compensator{config: resolvedConfig{Config: Config{RetryBackoffMin: time.Second, RetryBackoffMax: 10 * time.Second}}}
	for attempt, ceiling := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 3: 4 * time.Second, 4: 8 * time.Second, 5: 10 * time.Second, 50: 10 * time.Second} {
		for range 100 {
			d := c.backoff(attempt)
			if d < ceiling/2 || d > ceiling {
				t.Fatalf("attempt %d: %v outside [%v, %v]", attempt, d, ceiling/2, ceiling)
			}
		}
	}
}

func TestInvokeAndOutcome(t *testing.T) {
	c := &Compensator{config: resolvedConfig{Config: Config{HandlerTimeout: 20 * time.Millisecond, RetryBackoffMin: time.Second, RetryBackoffMax: time.Second}, retries: 2}}
	c.handlers.Store(mustRegistry(map[string]Handler{
		"panic":  func(context.Context, *Task) error { panic("boom") },
		"ignore": func(context.Context, *Task) error { time.Sleep(40 * time.Millisecond); return nil },
		"mutate": func(_ context.Context, task *Task) error { task.Attempt = 99; return nil },
	}))
	if err := c.invoke(context.Background(), &Task{Type: "panic"}); !errors.Is(err, ErrHandlerPanic) {
		t.Fatalf("panic: %v", err)
	}
	if err := c.invoke(context.Background(), &Task{Type: "ignore"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout ignored by handler should fail: %v", err)
	}
	if err := c.invoke(context.Background(), &Task{Type: "missing"}); !errors.Is(err, ErrNoHandler) {
		t.Fatalf("missing handler: %v", err)
	}
	task := &Task{Type: "mutate", Attempt: 1}
	if err := c.invoke(context.Background(), task); err != nil || task.Attempt != 1 {
		t.Fatalf("handler must receive a copy: %v %d", err, task.Attempt)
	}
	if s, _, _ := c.outcome(1, nil); s != StatusSucceeded {
		t.Fatal("success outcome")
	}
	if s, msg, d := c.outcome(2, errors.New("x")); s != StatusPending || msg != "x" || d <= 0 {
		t.Fatalf("retry outcome: %v %q %v", s, msg, d)
	}
	if s, _, _ := c.outcome(3, errors.New("x")); s != StatusFailed {
		t.Fatal("exhausted outcome")
	}
}

// fakeStorage 是内存版存储，按与 SQL 相同的令牌语义领取和落库。
type fakeStorage struct {
	mu    sync.Mutex
	tasks map[uuid.UUID]*fakeRow
	// beforeClaim 不为空时在每次领取前调用，用于在领取过程中注入事件。
	beforeClaim func(ctx context.Context)
}

type fakeRow struct {
	task   Task
	status Status
	token  int64
	due    time.Time
}

func newFakeStorage() *fakeStorage { return &fakeStorage{tasks: make(map[uuid.UUID]*fakeRow)} }

func (f *fakeStorage) add(n int) []uuid.UUID {
	tasks := make([]Task, n)
	ids := make([]uuid.UUID, n)
	for i := range tasks {
		ids[i] = uuid.Must(uuid.NewV7())
		tasks[i] = Task{ID: ids[i], Type: "t"}
	}
	_ = f.insert(context.Background(), nil, tasks)
	return ids
}

func (f *fakeStorage) insert(_ context.Context, _ *sqlx.Tx, tasks []Task) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, t := range tasks {
		// 与 SQL 语义一致：RunAt 决定首次可领取时间，零值表示立即。
		f.tasks[t.ID] = &fakeRow{task: t, status: StatusPending, due: t.RunAt}
	}
	return nil
}

func (f *fakeStorage) claim(ctx context.Context, limit int, token int64, types []string) ([]claimed, error) {
	if f.beforeClaim != nil {
		f.beforeClaim(ctx)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []claimed
	for _, row := range f.tasks {
		if len(out) == limit {
			break
		}
		if row.status < StatusSucceeded && !row.due.After(time.Now()) && slices.Contains(types, row.task.Type) {
			row.status, row.token = StatusRunning, token
			row.task.Attempt++
			row.due = time.Now().Add(time.Minute)
			out = append(out, claimed{Task: row.task, token: token})
		}
	}
	return out, nil
}

func (f *fakeStorage) finish(_ context.Context, c claimed, status Status, _ string, delay time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	row := f.tasks[c.ID]
	if row == nil || row.status != StatusRunning || row.token != c.token {
		return ErrLeaseLost
	}
	row.status, row.token, row.due = status, 0, time.Now().Add(delay)
	return nil
}

func (f *fakeStorage) abandon(_ context.Context, c claimed) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if row := f.tasks[c.ID]; row != nil && row.token == c.token {
		row.status, row.token, row.due = StatusPending, 0, time.Time{}
		row.task.Attempt--
	}
	return nil
}

func (f *fakeStorage) get(_ context.Context, id uuid.UUID) (Record, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	row := f.tasks[id]
	if row == nil {
		return Record{}, ErrNotFound
	}
	return Record{Task: row.task, Status: row.status, Attempts: row.task.Attempt}, nil
}

func (f *fakeStorage) retry(context.Context, uuid.UUID) error { return nil }
func (f *fakeStorage) cleanup(context.Context, Status, time.Duration) (int64, error) {
	return 0, nil
}
func (f *fakeStorage) stats(context.Context) (Stats, error) {
	return Stats{Pending: int64(f.count(StatusPending)), Running: int64(f.count(StatusRunning)), Failed: int64(f.count(StatusFailed))}, nil
}

func (f *fakeStorage) count(status Status) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, row := range f.tasks {
		if row.status == status {
			n++
		}
	}
	return n
}

// recordingMetrics 统计收到的事件，用于验证指标钩子被调用。
type recordingMetrics struct {
	mu       sync.Mutex
	executed map[Status]int
	claimed  atomic.Int64
	empty    atomic.Int64
}

func (m *recordingMetrics) Executed(e ExecEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.executed == nil {
		m.executed = map[Status]int{}
	}
	m.executed[e.Status]++
}
func (m *recordingMetrics) Cleaned(Status, int64) {}

func (m *recordingMetrics) Claimed(rows int, _ time.Duration, err error) {
	if err == nil {
		m.claimed.Add(int64(rows))
		if rows == 0 {
			m.empty.Add(1)
		}
	}
}

func (m *recordingMetrics) count(status Status) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.executed[status]
}

func testConfig(t *testing.T, c Config) resolvedConfig {
	t.Helper()
	c.TableSuffix = "test"
	c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	resolved, err := resolveConfig(c)
	if err != nil {
		t.Fatal(err)
	}
	return resolved
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met before timeout")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestBackgroundRespectsWorkerCount(t *testing.T) {
	store := newFakeStorage()
	store.add(200)
	var running, peak atomic.Int64
	handler := func(_ context.Context, task *Task) error {
		n := running.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(time.Millisecond)
		running.Add(-1)
		// 每个任务第一次失败，验证退避后会被再次领取。
		if task.Attempt == 1 {
			return errors.New("transient")
		}
		return nil
	}
	metrics := &recordingMetrics{}
	cfg := testConfig(t, Config{WorkerCount: 4, ScanInterval: 10 * time.Millisecond, RetryBackoffMin: time.Millisecond, RetryBackoffMax: 2 * time.Millisecond, Metrics: metrics})
	c, err := start(context.Background(), nil, store, cfg, mustRegistry(map[string]Handler{"t": handler}))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool { return store.count(StatusSucceeded) == 200 })
	waitFor(t, time.Second, func() bool { return metrics.empty.Load() > 0 })
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	if peak.Load() > 4 {
		t.Fatalf("concurrency %d exceeds worker count", peak.Load())
	}
	if len(c.slots) != 0 {
		t.Fatalf("leaked %d slots", len(c.slots))
	}
	if metrics.count(StatusPending) != 200 || metrics.count(StatusSucceeded) != 200 {
		t.Fatalf("unexpected metrics: %+v", metrics.executed)
	}
	if got := metrics.claimed.Load(); got != 400 {
		t.Fatalf("expected 200 initial claims and 200 retries, got %d", got)
	}
}

func TestCloseAbandonsInterruptedTasks(t *testing.T) {
	store := newFakeStorage()
	ids := store.add(2)
	started := make(chan struct{}, 2)
	handler := func(ctx context.Context, _ *Task) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	cfg := testConfig(t, Config{WorkerCount: 2, ScanInterval: 10 * time.Millisecond})
	c, err := start(context.Background(), nil, store, cfg, mustRegistry(map[string]Handler{"t": handler}))
	if err != nil {
		t.Fatal(err)
	}
	<-started
	<-started
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		r, _ := store.get(context.Background(), id)
		if r.Status != StatusPending || r.Attempts != 0 {
			t.Fatalf("interrupted task should be returned without consuming an attempt: %+v", r)
		}
	}
	if _, err = c.Get(context.Background(), ids[0]); !errors.Is(err, ErrClosed) {
		t.Fatalf("calls after Close: %v", err)
	}
	if err = c.Close(); err != nil {
		t.Fatal("Close must be idempotent")
	}
}

// Close 发生在领取过程中时领取不被取消，领到的任务由 worker 归还，不执行也不消耗次数。
func TestCloseDuringClaimReturnsTasks(t *testing.T) {
	store := newFakeStorage()
	ids := store.add(2)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var claimCanceled atomic.Bool
	store.beforeClaim = func(ctx context.Context) {
		once.Do(func() {
			close(entered)
			<-release
			claimCanceled.Store(ctx.Err() != nil)
		})
	}
	var calls atomic.Int64
	cfg := testConfig(t, Config{WorkerCount: 2, ScanInterval: time.Hour})
	c, err := start(context.Background(), nil, store, cfg, mustRegistry(map[string]Handler{"t": func(context.Context, *Task) error { calls.Add(1); return nil }}))
	if err != nil {
		t.Fatal(err)
	}
	<-entered
	closed := make(chan error)
	go func() { closed <- c.Close() }()
	waitFor(t, 5*time.Second, func() bool { return c.ctx.Err() != nil })
	close(release)
	if err = <-closed; err != nil {
		t.Fatal(err)
	}
	if claimCanceled.Load() {
		t.Fatal("claim must not be canceled by Close")
	}
	if calls.Load() != 0 {
		t.Fatalf("tasks claimed during Close must not run, ran %d", calls.Load())
	}
	for _, id := range ids {
		if r, _ := store.get(context.Background(), id); r.Status != StatusPending || r.Attempts != 0 {
			t.Fatalf("task claimed during Close should be returned without consuming an attempt: %+v", r)
		}
	}
}

func TestCanceledSuccessIsNotFailure(t *testing.T) {
	c := &Compensator{config: resolvedConfig{Config: Config{HandlerTimeout: time.Second}}}
	ctx, cancel := context.WithCancel(context.Background())
	c.handlers.Store(mustRegistry(map[string]Handler{"t": func(context.Context, *Task) error { cancel(); return nil }}))
	if err := c.invoke(ctx, &Task{Type: "t"}); err != nil {
		t.Fatalf("handler succeeded before cancellation was observed: %v", err)
	}
}

func TestTxAddRejectsDuplicateIDs(t *testing.T) {
	c := &Compensator{}
	c.handlers.Store(mustRegistry(map[string]Handler{"t": func(context.Context, *Task) error { return nil }}))
	tx := &Tx{c: c}
	id := uuid.Must(uuid.NewV7())
	if _, err := tx.Add(context.Background(), Task{ID: id, Type: "t"}); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Add(context.Background(), Task{ID: id, Type: "t"}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("duplicate ID: %v", err)
	}
	if _, err := tx.Add(context.Background(), Task{Type: "t"}); err == nil {
		t.Fatal("transaction must stay failed after an Add error")
	}
}

func TestRunnableReportsExhausted(t *testing.T) {
	metrics := &recordingMetrics{}
	c := &Compensator{config: testConfig(t, Config{Metrics: metrics})}
	tasks := []claimed{{Task: Task{ID: uuid.New()}}, {Task: Task{ID: uuid.New()}, exhausted: true}}
	if got := c.runnable(tasks); len(got) != 1 || &got[0] != &tasks[0] {
		t.Fatalf("runnable = %+v", got)
	}
	if metrics.count(StatusFailed) != 1 {
		t.Fatal("exhausted task must be reported")
	}
}

type cleanupStore struct {
	*fakeStorage
	successCalls, failedCalls atomic.Int64
}

func (s *cleanupStore) cleanup(_ context.Context, status Status, _ time.Duration) (int64, error) {
	if status == StatusFailed {
		s.failedCalls.Add(1)
		return 0, nil
	}
	if s.successCalls.Add(1) <= maxCleanupRounds {
		return 1, nil
	}
	return 0, nil
}

func TestCleanupCatchUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &cleanupStore{fakeStorage: newFakeStorage()}
		cfg := testConfig(t, Config{CleanupBatchSize: 1, FailedRetention: time.Hour,
			CleanupInterval: time.Minute, CleanupCatchUpInterval: 2 * time.Second})
		c, err := start(context.Background(), nil, store, cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		// 第一轮满批仍要检查失败任务，休息后追赶，清空后恢复普通周期。
		synctest.Wait()
		for _, step := range []struct {
			wait            time.Duration
			success, failed int64
		}{
			{time.Minute, maxCleanupRounds, 1},
			{time.Second, maxCleanupRounds, 1},
			{time.Second, maxCleanupRounds + 1, 2},
			{59 * time.Second, maxCleanupRounds + 1, 2},
			{time.Second, maxCleanupRounds + 2, 3},
		} {
			time.Sleep(step.wait)
			synctest.Wait()
			if ok, failed := store.successCalls.Load(), store.failedCalls.Load(); ok != step.success || failed != step.failed {
				t.Fatalf("step %+v: success=%d failed=%d", step, ok, failed)
			}
		}
	})
}

// 指定 RunAt 的任务在到期前不会被领取，到点后由扫描正常执行。
func TestScheduledTaskWaitsForDueTime(t *testing.T) {
	store := newFakeStorage()
	id := uuid.Must(uuid.NewV7())
	if err := store.insert(context.Background(), nil, []Task{{ID: id, Type: "t", RunAt: time.Now().Add(time.Hour)}}); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	cfg := testConfig(t, Config{WorkerCount: 1, ScanInterval: 5 * time.Millisecond})
	c, err := start(context.Background(), nil, store, cfg, mustRegistry(map[string]Handler{
		"t": func(context.Context, *Task) error { calls.Add(1); return nil },
	}))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // 扫描多轮，任务仍未到期
	if calls.Load() != 0 {
		t.Fatalf("task ran %d times before its due time", calls.Load())
	}
	if r, getErr := store.get(context.Background(), id); getErr != nil || r.Attempts != 0 || r.Status != StatusPending {
		t.Fatalf("scheduled task should stay untouched: %+v %v", r, getErr)
	}
	// 模拟时间到达：把到期时间推到过去，下一次扫描即可领取。
	store.mu.Lock()
	store.tasks[id].due = time.Now().Add(-time.Second)
	store.mu.Unlock()
	c.notify()
	waitFor(t, 5*time.Second, func() bool { return calls.Load() == 1 })
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
}

// 计划时间必须能被 RFC3339 表示；非法时间在登记阶段就被拒绝，不留给数据库报错。
func TestPrepareValidatesRunAt(t *testing.T) {
	c := &Compensator{}
	c.handlers.Store(mustRegistry(map[string]Handler{"t": func(context.Context, *Task) error { return nil }}))
	for _, runAt := range []time.Time{
		time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
		// 本地年份合法但换算成 UTC 后落到公元 0 年，同样无法表示为 RFC3339。
		time.Date(1, 1, 1, 0, 0, 0, 0, time.FixedZone("", 14*3600)),
	} {
		if _, err := c.prepare(Task{Type: "t", RunAt: runAt}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("run at %v: %v", runAt, err)
		}
	}
	last := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC).Add(-time.Nanosecond)
	task, err := c.prepare(Task{Type: "t", RunAt: last})
	if err != nil || !task.RunAt.Equal(last) {
		t.Fatalf("valid schedule rejected or altered: %+v %v", task, err)
	}
}

// 重试总时长按任务设置：0 表示不限制，非零时按毫秒保存，负数与亚毫秒值被拒绝。
func TestPrepareValidatesRetryDuration(t *testing.T) {
	c := &Compensator{}
	c.handlers.Store(mustRegistry(map[string]Handler{"t": func(context.Context, *Task) error { return nil }}))
	for _, d := range []time.Duration{-time.Second, time.Microsecond} {
		if _, err := c.prepare(Task{Type: "t", MaxRetryDuration: d}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("duration %v: %v", d, err)
		}
	}
	for _, d := range []time.Duration{0, time.Millisecond, time.Hour} {
		task, err := c.prepare(Task{Type: "t", MaxRetryDuration: d})
		if err != nil || task.MaxRetryDuration != d {
			t.Fatalf("duration %v rejected or altered: %+v %v", d, task, err)
		}
	}
}

func mustRegistry(handlers map[string]Handler) *registry {
	r, err := (*registry)(nil).with(handlers)
	if err != nil {
		panic(err)
	}
	return r
}

// 运行期间注册的类型立即开始被领取；重复、无效注册和关闭后注册都会被拒绝。
func TestRegisterAfterStart(t *testing.T) {
	store := newFakeStorage()
	ids := store.add(3)
	cfg := testConfig(t, Config{WorkerCount: 2, ScanInterval: time.Hour})
	c, err := start(context.Background(), nil, store, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.prepare(Task{Type: "t"}); !errors.Is(err, ErrNoHandler) {
		t.Fatalf("unregistered type must be rejected: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	if store.count(StatusPending) != 3 {
		t.Fatal("tasks must not be claimed before their type is registered")
	}
	var calls atomic.Int64
	handler := func(context.Context, *Task) error { calls.Add(1); return nil }
	if err = c.Register("t", handler); err != nil {
		t.Fatal(err)
	}
	// ScanInterval 为 1 小时，任务能被执行说明 Register 主动唤醒了扫描。
	waitFor(t, 5*time.Second, func() bool { return store.count(StatusSucceeded) == len(ids) })
	if _, err = c.prepare(Task{Type: "t"}); err != nil {
		t.Fatalf("registered type: %v", err)
	}
	if err = c.Register("t", handler); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("duplicate register: %v", err)
	}
	if err = c.RegisterAll(map[string]Handler{"u": handler, "": handler}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid type: %v", err)
	}
	if c.handlers.Load().get("u") != nil {
		t.Fatal("RegisterAll must be all-or-nothing")
	}
	if err = c.Register("v", nil); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("nil handler: %v", err)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	if err = c.Register("w", handler); !errors.Is(err, ErrClosed) {
		t.Fatalf("register after Close: %v", err)
	}
}
