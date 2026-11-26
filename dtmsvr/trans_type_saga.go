package dtmsvr

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/dtm-labs/dtm/client/dtmcli"
	"github.com/dtm-labs/dtm/client/dtmcli/dtmimp"
	"github.com/dtm-labs/logger"
)

type transSagaProcessor struct {
	*TransGlobal
	// clock is nil in production and may be replaced by tests with a manual clock.
	clock sagaClock
	// asyncWG tracks every branch transport goroutine started by ProcessOnce.
	// Tests use it to wait for late responses before finishing.
	asyncWG sync.WaitGroup
}

// waitAsyncBranches waits for all branch goroutines owned by this processor.
func (p *transSagaProcessor) waitAsyncBranches() {
	p.asyncWG.Wait()
}

type sagaClock interface {
	Now() time.Time
	After(time.Duration) <-chan time.Time
}

type systemSagaClock struct{}

func (systemSagaClock) Now() time.Time                         { return time.Now() }
func (systemSagaClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

func (p *transSagaProcessor) isTimeoutAt(now time.Time) bool {
	t := p.TransGlobal
	timeout := t.TimeoutToFail
	if t.TimeoutToFail == 0 && t.TransType != "saga" {
		timeout = conf.TimeoutToFail
	}
	if timeout == 0 || t.CreateTime == nil {
		return false
	}
	return now.Sub(*t.CreateTime)+NowForwardDuration >= time.Duration(timeout)*time.Second
}

const sagaWaitInterval = 3 * time.Second

func init() {
	registorProcessorCreator("saga", func(trans *TransGlobal) transProcessor {
		return &transSagaProcessor{TransGlobal: trans}
	})
}

func (t *transSagaProcessor) GenBranches() []TransBranch {
	branches := []TransBranch{}
	for i, step := range t.Steps {
		branch := fmt.Sprintf("%02d", i+1)
		for _, op := range []string{dtmimp.OpCompensate, dtmimp.OpAction} {
			branches = append(branches, TransBranch{
				Gid:      t.Gid,
				BranchID: branch,
				BinData:  t.BinPayloads[i],
				URL:      step[op],
				Op:       op,
				Status:   dtmcli.StatusPrepared,
			})
		}
	}
	return branches
}

type cSagaCustom struct {
	Orders     map[int][]int `json:"orders"`
	Concurrent bool          `json:"concurrent"`
	cOrders    map[int][]int
}

type branchResult struct {
	index      int
	status     string
	started    bool
	op         string
	err        error
	callStatus string
	callErr    error
}

func (t *transSagaProcessor) ProcessOnce(ctx context.Context, branches []TransBranch) error {
	// when saga tasks is fetched, it always need to process
	clock := t.clock
	if clock == nil {
		clock = systemSagaClock{}
	}
	timeLimit := clock.Now().Add(time.Duration(conf.RequestTimeout+2) * time.Second)
	processDone := make(chan struct{})
	defer close(processDone)

	logger.Debugf("status: %s timeout: %t", t.Status, t.isTimeoutAt(clock.Now()))
	abortReason := ""
	if t.Status == dtmcli.StatusSubmitted && t.isTimeoutAt(clock.Now()) {
		abortReason = fmt.Sprintf("Timeout after %d seconds", t.TimeoutToFail)
	}
	n := len(branches)

	csc := cSagaCustom{Orders: map[int][]int{}, cOrders: map[int][]int{}}
	if t.CustomData != "" {
		dtmimp.MustUnmarshalString(t.CustomData, &csc)
		for k, v := range csc.Orders {
			for _, b := range v {
				csc.cOrders[b] = append(csc.cOrders[b], k)
			}
		}
	}
	if csc.Concurrent || t.TimeoutToFail > 0 { // when saga is not normal, update branch sync
		t.updateBranchSync = true
	}
	// resultStats
	var rsAToStart, rsAStarted, rsADone, rsAFailed, rsASucceed, rsCStarted, rsCToStart, rsCDone, rsCSucceed int
	var failureError error
	branchResults := make([]branchResult, n) // save the branch result
	for i := 0; i < n; i++ {
		b := branches[i]
		if b.Op == dtmimp.OpAction {
			if b.Status == dtmcli.StatusPrepared {
				rsAToStart++
			} else if b.Status == dtmcli.StatusFailed {
				rsAFailed++
			}
		}
		branchResults[i] = branchResult{index: i, status: branches[i].Status, op: branches[i].Op}
	}
	shouldRun := func(current int) bool {
		// if !csc.Concurrent，then check the branch in previous step is succeed
		if !csc.Concurrent && current >= 2 && branchResults[current-2].status != dtmcli.StatusSucceed {
			return false
		}
		// if csc.concurrent, then check the Orders. origin one step correspond to 2 step in dtmsvr
		for _, pre := range csc.Orders[current/2] {
			if branchResults[pre*2+1].status != dtmcli.StatusSucceed {
				return false
			}
		}
		return true
	}
	shouldRollback := func(current int) bool {
		rollbacked := func(i int) bool {
			// current compensate op rollbacked or related action still prepared
			return branchResults[i].status == dtmcli.StatusSucceed || branchResults[i+1].status == dtmcli.StatusPrepared
		}
		if rollbacked(current) {
			return false
		}
		// if !csc.Concurrent，then check the branch in next step is rollbacked
		if !csc.Concurrent && current < n-2 && !rollbacked(current+2) {
			return false
		}
		// if csc.concurrent, then check the cOrders. origin one step correspond to 2 step
		for _, next := range csc.cOrders[current/2] {
			if !rollbacked(2 * next) {
				return false
			}
		}
		return true
	}
	resultChan := make(chan branchResult, n+1)
	inflightActions := map[int]struct{}{}
	acceptActionResults := true
	allowActionRetry := true

	// asyncExecBranch performs only the transport call. All TransGlobal and
	// branch store writes stay on the ProcessOnce goroutine. The caller makes
	// shallow snapshots on the ProcessOnce goroutine, so transport goroutines
	// never race with later updates to the mutable TransGlobal fields.
	asyncExecBranch := func(callGlobal TransGlobal, branchCall TransBranch, callCtx context.Context, i int) {
		defer t.asyncWG.Done()
		var callStatus string
		var callErr error
		func() {
			defer func() {
				if x := recover(); x != nil {
					callErr = dtmimp.AsError(x)
					callStatus = ""
				}
			}()
			callStatus, callErr = callGlobal.getBranchResult(callCtx, &branchCall)
		}()
		r := branchResult{
			index:      i,
			status:     callStatus,
			callStatus: callStatus,
			op:         branchCall.Op,
			err:        branchCall.Error,
			callErr:    callErr,
		}
		if r.status == "" {
			r.status = branchCall.Status
		}
		if callErr != nil && !errors.Is(callErr, dtmcli.ErrOngoing) {
			logger.Errorf("exec branch %s %s %s error: %v", branchCall.BranchID, branchCall.Op, branchCall.URL, callErr)
		}

		// ProcessOnce has returned. Do not touch the store from this goroutine.
		select {
		case <-processDone:
			logger.Warnf("saga late branch result discarded after ProcessOnce gid: %s branch: %s op: %s status: %s",
				callGlobal.Gid, branchCall.BranchID, branchCall.Op, r.status)
			return
		default:
		}
		select {
		case resultChan <- r:
		case <-processDone:
			logger.Warnf("saga late branch result discarded after ProcessOnce gid: %s branch: %s op: %s status: %s",
				callGlobal.Gid, branchCall.BranchID, branchCall.Op, r.status)
		}
	}
	dispatchBranch := func(i int) {
		br := &branchResults[i]
		br.started = true
		if br.op == dtmimp.OpAction {
			inflightActions[i] = struct{}{}
		}
		callGlobal := *t.TransGlobal
		branchCall := branches[i]
		callCtx := NewAsyncContext(ctx)
		t.asyncWG.Add(1)
		go asyncExecBranch(callGlobal, branchCall, callCtx, i)
	}
	pickToRunActions := func() []int {
		toRun := []int{}
		for current := 1; current < n; current += 2 {
			br := &branchResults[current]
			if !br.started && br.status == dtmcli.StatusPrepared && shouldRun(current) {
				toRun = append(toRun, current)
			}
		}
		logger.Debugf("toRun picked for action is: %v branchResults: %v compensate orders: %v", toRun, branchResults, csc.cOrders)
		return toRun
	}
	pickToRunCompensates := func() []int {
		toRun := []int{}
		for current := n - 2; current >= 0; current -= 2 {
			br := &branchResults[current]
			if !br.started && br.status == dtmcli.StatusPrepared && shouldRollback(current) {
				toRun = append(toRun, current)
			}
		}
		logger.Debugf("toRun picked for compensate is: %v branchResults: %v compensate orders: %v", toRun, branchResults, csc.cOrders)
		return toRun
	}
	runBranches := func(toRun []int) {
		for _, b := range toRun {
			branchResults[b].started = true
			if branchResults[b].op == dtmimp.OpAction {
				rsAStarted++
			} else {
				rsCStarted++
			}
			dispatchBranch(b)
		}
	}
	handleBranchResult := func(r branchResult) {
		if r.op == dtmimp.OpAction && !acceptActionResults {
			logger.Warnf("saga late action result ignored gid: %s branch: %s op: %s status: %s",
				t.Gid, branches[r.index].BranchID, r.op, r.status)
			return
		}

		br := &branchResults[r.index]
		b := &branches[r.index]
		if r.err != nil {
			b.Error = r.err
		}
		// All status/global/index writes happen on this goroutine.
		t.applyBranchResult(b, r.index, r.callStatus, r.callErr)
		br.status = b.Status

		if r.op == dtmimp.OpAction {
			delete(inflightActions, r.index)
			// if t.RetryLimit > 0, should check the retry count. Retries are only
			// driven by the forward phase; settlement consumes final/current replies.
			if allowActionRetry && t.RetryLimit > 0 && (br.status == dtmcli.StatusPrepared || br.status == dtmcli.StatusSubmitted) {
				// if t.RetryCount < t.RetryLimit, branch will be retried util RetryLimit = 0
				if t.RetryCount < t.RetryLimit {
					t.RetryCount++
					logger.Infof("Retrying branch %s %s %s, t.RetryLimit: %d, t.RetryCount: %d",
						b.BranchID, b.Op, b.URL, t.RetryLimit, t.RetryCount)
					dispatchBranch(r.index)
					return
				}
				// if t.RetryCount = t.RetryLimit, trans will be aborted after settlement
				abortReason = fmt.Sprintf("RetryCount is greater than RetryLimit, RetryLimit: %v", t.RetryLimit)
				return
			}
			rsADone++
			if r.status == dtmcli.StatusFailed {
				rsAFailed++
				failureError = r.err
			} else if r.status == dtmcli.StatusSucceed {
				rsASucceed++
			}
		} else {
			rsCDone++
			if r.status == dtmcli.StatusSucceed {
				rsCSucceed++
			}
		}
		logger.Debugf("branch done: %v", r)
	}
	waitDoneOnce := func(waitTimeout time.Duration) bool {
		select {
		case r := <-resultChan:
			handleBranchResult(r)
			return false
		case <-clock.After(waitTimeout):
			logger.Debugf("wait once for done")
			return true
		}
	}
	drainReadyResults := func() {
		for {
			select {
			case r := <-resultChan:
				handleBranchResult(r)
			default:
				return
			}
		}
	}
	branchRefs := func(indexes map[int]struct{}) []string {
		refs := make([]string, 0, len(indexes))
		for i := range indexes {
			refs = append(refs, fmt.Sprintf("%s/%s", branches[i].BranchID, branches[i].Op))
		}
		sort.Strings(refs)
		return refs
	}
	settleInflightActions := func(trigger string) {
		allowActionRetry = false
		settleStart := time.Now()
		logger.Infof("saga action settlement start gid: %s trigger: %s inflight: %v time_limit: %s",
			t.Gid, trigger, branchRefs(inflightActions), timeLimit.Format(time.RFC3339Nano))
		for len(inflightActions) > 0 && clock.Now().Before(timeLimit) {
			waitTimeout := sagaWaitInterval
			if remaining := timeLimit.Sub(clock.Now()); remaining < waitTimeout {
				waitTimeout = remaining
			}
			if waitTimeout < 0 {
				waitTimeout = 0
			}
			if waitDoneOnce(waitTimeout) {
				// A timer tick may race with an already buffered result.
				drainReadyResults()
			}
		}
		// Prefer a result that is already present over conservative compensation.
		drainReadyResults()
		conservative := branchRefs(inflightActions)
		if len(conservative) > 0 {
			logger.Warnf("saga action settlement deadline exceeded gid: %s conservative_compensate_branches: %v",
				t.Gid, conservative)
		}
		logger.Infof("saga action settlement done gid: %s cost: %s rsAStarted: %d rsADone: %d conservative: %v",
			t.Gid, time.Since(settleStart), rsAStarted, rsADone, conservative)
		// These calls are now handled by the conservative prepared -> succeed rule.
		inflightActions = map[int]struct{}{}
	}
	prepareToCompensate := func() {
		toRun := pickToRunActions()
		for _, b := range toRun { // flag started
			branchResults[b].started = true
		}
		for i := 1; i < len(branchResults); i += 2 {
			// these branches may have run. so flag them to status succeed, then run the corresponding
			// compensate
			if branchResults[i].started && branchResults[i].status == dtmcli.StatusPrepared {
				branchResults[i].status = dtmcli.StatusSucceed
			}
		}
		for i, b := range branchResults {
			if b.op == dtmimp.OpCompensate && b.status != dtmcli.StatusSucceed &&
				branchResults[i+1].status != dtmcli.StatusPrepared {
				rsCToStart++
			}
		}
		logger.Debugf("rsCToStart: %d branchResults: %v", rsCToStart, branchResults)
	}
	for abortReason == "" && clock.Now().Before(timeLimit) && t.Status == dtmcli.StatusSubmitted && !t.isTimeoutAt(clock.Now()) && rsAFailed == 0 {
		toRun := pickToRunActions()
		runBranches(toRun)
		if len(inflightActions) == 0 { // no branch is running, so break
			break
		}
		waitDoneOnce(sagaWaitInterval)
	}
	if abortReason == "" && t.Status == dtmcli.StatusSubmitted && rsAFailed == 0 && rsAToStart == rsASucceed {
		t.changeStatus(dtmcli.StatusSucceed)
		return nil
	}
	if abortReason == "" && t.Status == dtmcli.StatusSubmitted && rsAFailed > 0 {
		msg := "fail message lost"
		if failureError != nil { // handle the case if branch failed and saved, and then crash
			msg = failureError.Error()
		}
		abortReason = msg
	}
	if abortReason == "" && t.Status == dtmcli.StatusSubmitted && t.isTimeoutAt(clock.Now()) {
		abortReason = fmt.Sprintf("Timeout after %d seconds", t.TimeoutToFail)
	}
	if abortReason != "" && t.Status == dtmcli.StatusSubmitted {
		// Keep the global status submitted while the remaining action results are
		// persisted so LockGlobalSaveBranches still matches the stored status.
		settleInflightActions(abortReason)
		acceptActionResults = false
		t.changeStatus(dtmcli.StatusAborting, withRollbackReason(abortReason))
	}
	if t.Status == dtmcli.StatusAborting {
		acceptActionResults = false
		prepareToCompensate()
	}
	compensationRound := 0
	for t.Status == dtmcli.StatusAborting {
		// The first compensation wave is always dispatched, even if action
		// settlement used the whole timeLimit. If the deadline is already past,
		// continue draining results from compensation calls already started, but
		// do not start another wave after all started calls have settled.
		if compensationRound > 0 && !clock.Now().Before(timeLimit) && rsCStarted == rsCDone {
			break
		}
		toRun := pickToRunCompensates()
		runBranches(toRun)
		compensationRound++
		if rsCDone == rsCToStart { // no branch is running, so break
			break
		}
		logger.Debugf("rsCDone: %d rsCStarted: %d rsCToStart: %d", rsCDone, rsCStarted, rsCToStart)
		if waitDoneOnce(sagaWaitInterval) && !clock.Now().Before(timeLimit) {
			break
		}
	}
	if t.Status == dtmcli.StatusAborting && rsCToStart == rsCSucceed {
		t.changeStatus(dtmcli.StatusFailed)
	}
	return nil
}
