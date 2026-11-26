package dtmsvr

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dtm-labs/dtm/client/dtmcli"
	"github.com/dtm-labs/dtm/dtmsvr/storage"
	"github.com/dtm-labs/dtm/dtmsvr/storage/boltdb"
	"github.com/dtm-labs/logger"
	"github.com/stretchr/testify/require"
)

type orderRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *orderRecorder) add(event string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

func (r *orderRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

type manualClock struct {
	mu         sync.Mutex
	now        time.Time
	timers     []*manualTimer
	afterCalls chan time.Duration
}

type manualTimer struct {
	deadline time.Time
	ch       chan time.Time
}

func newManualClock() *manualClock {
	return &manualClock{now: time.Now(), afterCalls: make(chan time.Duration, 128)}
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
	} else {
		c.timers = append(c.timers, &manualTimer{deadline: c.now.Add(d), ch: ch})
	}
	select {
	case c.afterCalls <- d:
	default:
	}
	return ch
}

func (c *manualClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	due := make([]*manualTimer, 0, len(c.timers))
	remaining := c.timers[:0]
	for _, timer := range c.timers {
		if !timer.deadline.After(c.now) {
			due = append(due, timer)
		} else {
			remaining = append(remaining, timer)
		}
	}
	c.timers = remaining
	now := c.now
	c.mu.Unlock()
	for _, timer := range due {
		timer.ch <- now
	}
}

type instrumentedSagaStore struct {
	storage.Store
	rec *orderRecorder

	lockCalls   atomic.Int64
	touchCalls  atomic.Int64
	changeCalls atomic.Int64

	aFailedOnce sync.Once
	AFailed     chan struct{}
	bStoredOnce sync.Once
	BStored     chan struct{}
}

func (s *instrumentedSagaStore) LockGlobalSaveBranches(gid string, status string, branches []storage.TransBranchStore, branchStart int) {
	s.lockCalls.Add(1)
	s.Store.LockGlobalSaveBranches(gid, status, branches, branchStart)
	for _, branch := range branches {
		if branch.BranchID == "01" && branch.Op == "action" && branch.Status == dtmcli.StatusFailed {
			s.aFailedOnce.Do(func() { close(s.AFailed) })
		}
		if branch.BranchID == "02" && branch.Op == "action" && branch.Status == dtmcli.StatusSucceed {
			s.rec.add("B-action-stored")
			s.bStoredOnce.Do(func() { close(s.BStored) })
		}
	}
}

func (s *instrumentedSagaStore) TouchCronTime(global *storage.TransGlobalStore, nextCronInterval int64, nextCronTime *time.Time) {
	s.touchCalls.Add(1)
	s.Store.TouchCronTime(global, nextCronInterval, nextCronTime)
}

func (s *instrumentedSagaStore) ChangeGlobalStatus(global *storage.TransGlobalStore, newStatus string, updates []string, finished bool) {
	s.changeCalls.Add(1)
	s.Store.ChangeGlobalStatus(global, newStatus, updates, finished)
}

type settlementEnv struct {
	rec   *orderRecorder
	clock *manualClock
	bolt  *boltdb.Store
	store *instrumentedSagaStore

	releaseB chan struct{}
	bEntered chan struct{}

	aSecondOngoing chan struct{}

	cCompEntered chan struct{}
	allowCComp   chan struct{}
	bCompEntered chan struct{}

	aActionCalls atomic.Int32
	bActionCalls atomic.Int32
	cActionCalls atomic.Int32
	aCompCalls   atomic.Int32
	bCompCalls   atomic.Int32
	cCompCalls   atomic.Int32
}

type captureLogger struct {
	mu    sync.Mutex
	warns []string
}

func (l *captureLogger) Debugf(string, ...interface{}) {}
func (l *captureLogger) Infof(string, ...interface{})  {}
func (l *captureLogger) Warnf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warns = append(l.warns, fmt.Sprintf(format, args...))
}
func (l *captureLogger) Errorf(string, ...interface{}) {}

func (l *captureLogger) warnContains(sub string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, msg := range l.warns {
		if strings.Contains(msg, sub) {
			return true
		}
	}
	return false
}

func setupSettlementTest(t *testing.T) (*settlementEnv, *captureLogger) {
	t.Helper()
	loggerCapture := &captureLogger{}
	logger.WithLogger(loggerCapture)

	boltStore, err := boltdb.NewStoreAt(filepath.Join(t.TempDir(), "dtm.bolt"), 0, 10)
	require.NoError(t, err)
	rec := &orderRecorder{}
	instrumented := &instrumentedSagaStore{
		Store:   boltStore,
		rec:     rec,
		AFailed: make(chan struct{}),
		BStored: make(chan struct{}),
	}
	env := &settlementEnv{
		rec:            rec,
		clock:          newManualClock(),
		bolt:           boltStore,
		store:          instrumented,
		releaseB:       make(chan struct{}),
		bEntered:       make(chan struct{}, 1),
		aSecondOngoing: make(chan struct{}, 1),
		cCompEntered:   make(chan struct{}, 1),
		allowCComp:     make(chan struct{}),
		bCompEntered:   make(chan struct{}, 1),
	}

	oldGetStore := getStore
	getStore = func() storage.Store { return instrumented }
	oldDriver := conf.Store.Driver
	oldRequestTimeout := conf.RequestTimeout
	oldRetryInterval := conf.RetryInterval
	conf.Store.Driver = "boltdb"
	conf.RequestTimeout = 10
	conf.RetryInterval = 10

	t.Cleanup(func() {
		getStore = oldGetStore
		conf.Store.Driver = oldDriver
		conf.RequestTimeout = oldRequestTimeout
		conf.RetryInterval = oldRetryInterval
		_ = boltStore.Close()
		logger.InitLog("info")
	})
	return env, loggerCapture
}

func (e *settlementEnv) startServer(t *testing.T, aMode string, gateCComp bool) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	write := func(w http.ResponseWriter, code int, body string) {
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}

	mux.HandleFunc("/a/action", func(w http.ResponseWriter, r *http.Request) {
		n := e.aActionCalls.Add(1)
		if aMode == "ongoing-twice" {
			if n <= 2 {
				write(w, http.StatusTooEarly, dtmcli.ResultOngoing)
				if n == 2 {
					select {
					case e.aSecondOngoing <- struct{}{}:
					default:
					}
				}
				return
			}
			write(w, http.StatusOK, dtmcli.ResultSuccess)
			return
		}
		if aMode == "success" {
			write(w, http.StatusOK, dtmcli.ResultSuccess)
			return
		}
		write(w, http.StatusConflict, dtmcli.ResultFailure)
	})
	mux.HandleFunc("/b/action", func(w http.ResponseWriter, r *http.Request) {
		e.bActionCalls.Add(1)
		select {
		case e.bEntered <- struct{}{}:
		default:
		}
		<-e.releaseB
		write(w, http.StatusOK, dtmcli.ResultSuccess)
	})
	mux.HandleFunc("/c/action", func(w http.ResponseWriter, r *http.Request) {
		e.cActionCalls.Add(1)
		write(w, http.StatusOK, dtmcli.ResultSuccess)
	})

	compHandler := func(name string, calls *atomic.Int32, entered chan struct{}, gate chan struct{}) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			e.rec.add(name + "-comp-request")
			if entered != nil {
				select {
				case entered <- struct{}{}:
				default:
				}
			}
			if gate != nil {
				<-gate
			}
			write(w, http.StatusOK, dtmcli.ResultSuccess)
		}
	}
	mux.Handle("/a/compensate", compHandler("A", &e.aCompCalls, nil, nil))
	mux.Handle("/b/compensate", compHandler("B", &e.bCompCalls, e.bCompEntered, nil))
	mux.Handle("/c/compensate", compHandler("C", &e.cCompCalls, e.cCompEntered, func() chan struct{} {
		if gateCComp {
			return e.allowCComp
		}
		return nil
	}()))

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	t.Cleanup(func() {
		select {
		case <-e.releaseB:
		default:
			close(e.releaseB)
		}
		if gateCComp {
			select {
			case <-e.allowCComp:
			default:
				close(e.allowCComp)
			}
		}
	})
	return srv
}

func settlementSteps(srv *httptest.Server, count int) []map[string]string {
	names := []string{"a", "b", "c"}
	steps := make([]map[string]string, count)
	for i := 0; i < count; i++ {
		steps[i] = map[string]string{
			"action":     fmt.Sprintf("%s/%s/action", srv.URL, names[i]),
			"compensate": fmt.Sprintf("%s/%s/compensate", srv.URL, names[i]),
		}
	}
	return steps
}

func newSettlementProcessor(t *testing.T, env *settlementEnv, gid string, steps []map[string]string, retryLimit int64, customData string) *transSagaProcessor {
	t.Helper()
	now := time.Now()
	payloads := make([][]byte, len(steps))
	for i := range payloads {
		payloads[i] = []byte(fmt.Sprintf("business-body-%d", i))
	}
	global := &TransGlobal{TransGlobalStore: storage.TransGlobalStore{
		Gid:              gid,
		TransType:        "saga",
		Status:           dtmcli.StatusSubmitted,
		Protocol:         "http",
		Steps:            steps,
		BinPayloads:      payloads,
		CustomData:       customData,
		NextCronInterval: 10,
		NextCronTime:     &now,
	}}
	global.CreateTime = &now
	global.UpdateTime = &now
	global.RetryLimit = retryLimit
	p := &transSagaProcessor{TransGlobal: global, clock: env.clock}
	branches := p.GenBranches()
	require.NoError(t, GetStore().MaySaveNewTrans(&global.TransGlobalStore, branches))
	global.lastTouched = time.Now()
	t.Cleanup(func() {
		select {
		case <-env.releaseB:
		default:
			close(env.releaseB)
		}
		select {
		case <-env.allowCComp:
		default:
			close(env.allowCComp)
		}
		p.waitAsyncBranches()
	})
	return p
}

func runSettlementOnce(t *testing.T, p *transSagaProcessor, env *settlementEnv, branches []TransBranch) (<-chan struct{}, <-chan error) {
	t.Helper()
	done := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		defer close(done)
		defer func() {
			if recovered := recover(); recovered != nil {
				errCh <- fmt.Errorf("ProcessOnce panicked: %v", recovered)
			}
		}()
		errCh <- p.ProcessOnce(context.Background(), branches)
	}()
	t.Cleanup(func() {
		select {
		case <-env.releaseB:
		default:
			close(env.releaseB)
		}
		select {
		case <-env.allowCComp:
		default:
			close(env.allowCComp)
		}
		waitSettlementChan(t, done, "ProcessOnce cleanup")
	})
	return done, errCh
}

func waitSettlementChan(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func waitSettlementWG(t *testing.T, p *transSagaProcessor) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		p.waitAsyncBranches()
		close(done)
	}()
	waitSettlementChan(t, done, "all ProcessOnce branch goroutines to exit")
}

func waitAfterCall(t *testing.T, clock *manualClock, expected time.Duration) {
	t.Helper()
	select {
	case d := <-clock.afterCalls:
		require.Equal(t, expected, d)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for controllable waitDoneOnce timer")
	}
}

func branchStatuses(branches []storage.TransBranchStore) []string {
	statuses := make([]string, 0, len(branches))
	for _, branch := range branches {
		statuses = append(statuses, branch.Status)
	}
	return statuses
}

func TestSagaConcurrentInFlightSuccessSettlement(t *testing.T) {
	env, _ := setupSettlementTest(t)
	srv := env.startServer(t, "failure", true)
	const custom = `{"concurrent":true,"orders":{"2":[1]}}`
	p := newSettlementProcessor(t, env, "saga-inflight-success", settlementSteps(srv, 3), 0, custom)
	branches := p.GenBranches()
	// GenBranches was already used inside newSettlementProcessor for storage; use
	// the stored order by regenerating the same deterministic branch set.
	done, errCh := runSettlementOnce(t, p, env, branches)

	waitSettlementChan(t, env.bEntered, "B action handler to start")
	waitSettlementChan(t, env.store.AFailed, "A failed result to be stored")
	require.Empty(t, env.rec.snapshot(), "compensation must not start while B is in flight")

	close(env.releaseB)
	waitSettlementChan(t, env.cCompEntered, "C compensation to start")
	waitSettlementChan(t, env.store.BStored, "B success result to be stored")

	events := env.rec.snapshot()
	bStoredAt := -1
	for i, event := range events {
		if event == "B-action-stored" {
			bStoredAt = i
			break
		}
	}
	require.GreaterOrEqual(t, bStoredAt, 0)
	for i, event := range events {
		if i < bStoredAt {
			require.NotContains(t, event, "comp-request")
		}
	}

	select {
	case <-env.bCompEntered:
		t.Fatal("B compensation started before gated C compensation returned")
	default:
	}

	close(env.allowCComp)
	waitSettlementChan(t, env.bCompEntered, "B compensation after C compensation returns")
	waitSettlementChan(t, done, "ProcessOnce to finish")
	require.NoError(t, <-errCh)
	waitSettlementWG(t, p)

	require.EqualValues(t, 0, env.cActionCalls.Load())
	require.EqualValues(t, 1, env.aCompCalls.Load())
	require.EqualValues(t, 1, env.bCompCalls.Load())
	require.EqualValues(t, 1, env.cCompCalls.Load())

	events = env.rec.snapshot()
	require.Contains(t, events, "C-comp-request")
	require.Contains(t, events, "B-comp-request")
	require.Less(t, strings.Index(fmt.Sprint(events), "C-comp-request"), strings.Index(fmt.Sprint(events), "B-comp-request"))

	global := GetStore().FindTransGlobalStore("saga-inflight-success")
	require.Equal(t, dtmcli.StatusFailed, global.Status)
	storedBranches := GetStore().FindBranches("saga-inflight-success")
	require.Equal(t, []string{
		dtmcli.StatusSucceed,  // 01 compensate A
		dtmcli.StatusFailed,   // 01 action A
		dtmcli.StatusSucceed,  // 02 compensate B
		dtmcli.StatusSucceed,  // 02 action B
		dtmcli.StatusSucceed,  // 03 compensate C
		dtmcli.StatusPrepared, // 03 action C never dispatched
	}, branchStatuses(storedBranches))
}

func TestSagaConcurrentInFlightDeadlineDiscardsLateResult(t *testing.T) {
	env, logs := setupSettlementTest(t)
	srv := env.startServer(t, "failure", false)
	const custom = `{"concurrent":true,"orders":{"2":[1]}}`
	p := newSettlementProcessor(t, env, "saga-inflight-deadline", settlementSteps(srv, 3), 0, custom)
	branches := p.GenBranches()
	done, errCh := runSettlementOnce(t, p, env, branches)

	waitSettlementChan(t, env.bEntered, "B action handler to start")
	waitSettlementChan(t, env.store.AFailed, "A failed result to be stored")

	// The forward wait and then the settlement wait each install a controllable
	// 3s timer. Wait for both before moving the manual clock beyond
	// RequestTimeout(10)+2 seconds.
	waitAfterCall(t, env.clock, sagaWaitInterval)
	waitAfterCall(t, env.clock, sagaWaitInterval)
	env.clock.Advance(13 * time.Second)

	waitSettlementChan(t, done, "ProcessOnce to finish after deadline")
	require.NoError(t, <-errCh)

	require.EqualValues(t, 1, env.aCompCalls.Load())
	require.EqualValues(t, 1, env.bCompCalls.Load())
	require.EqualValues(t, 0, env.cActionCalls.Load())
	require.EqualValues(t, 0, env.cCompCalls.Load())

	globalBefore := GetStore().FindTransGlobalStore("saga-inflight-deadline")
	require.Equal(t, dtmcli.StatusFailed, globalBefore.Status)
	indexBefore, err := env.bolt.SnapshotIndexEntries()
	require.NoError(t, err)
	lockBefore := env.store.lockCalls.Load()
	touchBefore := env.store.touchCalls.Load()
	changeBefore := env.store.changeCalls.Load()

	close(env.releaseB)
	waitSettlementWG(t, p)

	require.True(t, logs.warnContains("saga late branch result discarded"), "expected Warn log for late B result")
	require.True(t, logs.warnContains("02/action"), "Warn log should identify late branch without BinData")

	globalAfter := GetStore().FindTransGlobalStore("saga-inflight-deadline")
	require.Equal(t, dtmcli.StatusFailed, globalAfter.Status)
	indexAfter, err := env.bolt.SnapshotIndexEntries()
	require.NoError(t, err)
	require.Equal(t, indexBefore, indexAfter)
	require.Equal(t, lockBefore, env.store.lockCalls.Load())
	require.Equal(t, touchBefore, env.store.touchCalls.Load())
	require.Equal(t, changeBefore, env.store.changeCalls.Load())

	storedBranches := GetStore().FindBranches("saga-inflight-deadline")
	statuses := branchStatuses(storedBranches)
	require.Equal(t, dtmcli.StatusFailed, statuses[1], "A action is failed")
	require.Equal(t, dtmcli.StatusPrepared, statuses[3], "late B result is discarded")
}

func TestSagaConcurrentRetryLimitSettlesInFlight(t *testing.T) {
	env, _ := setupSettlementTest(t)
	srv := env.startServer(t, "ongoing-twice", false)
	const custom = `{"concurrent":true}`
	p := newSettlementProcessor(t, env, "saga-retry-limit-settlement", settlementSteps(srv, 2), 1, custom)
	branches := p.GenBranches()
	done, errCh := runSettlementOnce(t, p, env, branches)

	waitSettlementChan(t, env.bEntered, "B action handler to start")
	waitSettlementChan(t, env.aSecondOngoing, "A to return ONGOING twice")
	baseNow := env.clock.Now()

	close(env.releaseB)
	waitSettlementChan(t, done, "ProcessOnce to finish without advancing clock")
	require.NoError(t, <-errCh)
	require.True(t, env.clock.Now().Equal(baseNow), "test clock must not advance")
	waitSettlementWG(t, p)

	require.EqualValues(t, 2, env.aActionCalls.Load())
	require.EqualValues(t, 1, env.bActionCalls.Load())
	require.EqualValues(t, 1, env.aCompCalls.Load())
	require.EqualValues(t, 1, env.bCompCalls.Load())
	global := GetStore().FindTransGlobalStore("saga-retry-limit-settlement")
	require.Equal(t, dtmcli.StatusFailed, global.Status)
}

func TestSagaConcurrentTimeoutToFailSettlesInFlight(t *testing.T) {
	env, _ := setupSettlementTest(t)
	srv := env.startServer(t, "success", false)
	const custom = `{"concurrent":true,"orders":{"2":[1]}}`
	p := newSettlementProcessor(t, env, "saga-timeout-to-fail-settlement", settlementSteps(srv, 3), 0, custom)
	p.TimeoutToFail = 1
	branches := p.GenBranches()
	done, errCh := runSettlementOnce(t, p, env, branches)

	waitSettlementChan(t, env.bEntered, "B action handler to start")
	// Fire the forward wait timer. Advancing beyond TimeoutToFail makes the
	// next loop condition choose the same settlement path as FAILURE.
	waitAfterCall(t, env.clock, sagaWaitInterval)
	env.clock.Advance(3*time.Second + 10*time.Millisecond)

	close(env.releaseB)
	waitSettlementChan(t, done, "timeout-triggered ProcessOnce to settle B and compensate")
	require.NoError(t, <-errCh)
	waitSettlementWG(t, p)

	require.EqualValues(t, 1, env.bActionCalls.Load())
	require.EqualValues(t, 0, env.cActionCalls.Load())
	require.EqualValues(t, 1, env.aCompCalls.Load())
	require.EqualValues(t, 1, env.bCompCalls.Load())
	require.EqualValues(t, 1, env.cCompCalls.Load())
	global := GetStore().FindTransGlobalStore("saga-timeout-to-fail-settlement")
	require.Equal(t, dtmcli.StatusFailed, global.Status)
}
