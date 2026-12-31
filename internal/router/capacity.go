package router

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/mostlygeek/llama-swap/internal/config"
	"github.com/mostlygeek/llama-swap/internal/logmon"
	"github.com/mostlygeek/llama-swap/internal/process"
	"github.com/mostlygeek/llama-swap/internal/router/scheduler"
)

// Capacity shares process and scheduling machinery with Group and Matrix.
type Capacity struct {
	*baseRouter
	planner *capacitySwapper
}

// NewCapacity validates resource limits and starts a router using the shared
// process lifecycle and scheduler with capacity-based eviction planning.
func NewCapacity(conf config.Config, logs *logmon.Group) (*Capacity, error) {
	capacity := conf.Routing.Router.Settings.Capacity
	if err := config.ValidateCapacity(capacity, conf.Models); err != nil {
		return nil, err
	}
	planner := &capacitySwapper{capacity: capacity, models: conf.Models, logger: logs.ProxyLogs}
	processes := make(map[string]process.Process, len(conf.Models))
	base, err := newBaseRouter("capacity", conf, processes, logs.ProxyLogs, planner)
	if err != nil {
		return nil, fmt.Errorf("creating base router: %w", err)
	}
	planner.SetOnContentionExpired(func(modelID string) {
		base.Unload(0, modelID)
	})
	for id, model := range conf.Models {
		p, err := process.New(base.procCtx, id, model, logmon.NewWriter(logs.UpstreamLogs), logs.ProxyLogs)
		if err != nil {
			base.shutdownFn()
			base.procCancel()
			return nil, fmt.Errorf("creating process for %q: %w", id, err)
		}
		processes[id] = p
	}
	go base.run()
	return &Capacity{baseRouter: base, planner: planner}, nil
}

// Shutdown stops contention timers before the shared router teardown.
func (c *Capacity) Shutdown(timeout time.Duration) error {
	c.planner.stopTimers()
	return c.baseRouter.Shutdown(timeout)
}

type capacitySwapper struct {
	capacity      *config.CapacityConfig
	searchLimit   int // zero uses the production node budget; tests may lower it
	searchNodes   int
	searchLimited bool
	models        map[string]config.ModelConfig
	logger        *logmon.Monitor

	// capacity state is shared with resize completion goroutines.
	stateMu      sync.Mutex
	current      map[string]map[string]int64
	pending      map[string]map[string]int64
	contention   map[string]*contentionState
	now          func() time.Time
	schedule     func(time.Duration, func()) func()
	onExpire     func(modelID string)
	stateStopped bool

	// The scheduler plans and commits on a single event-loop goroutine.
	lastTarget   string
	lastRunning  []string
	lastInFlight map[string]int
	lastEvict    []string
	lastValid    bool
}

type contentionState struct {
	higher   map[string]struct{}
	deadline time.Time
	cancel   func()
}

// EvictionFor plans evictions for a resident snapshot, caching the decision for
// the scheduler's subsequent OnSwapStart call on the same event-loop goroutine.
func (s *capacitySwapper) EvictionFor(target string, running []string, inFlight map[string]int) []string {
	if s.lastValid && s.lastTarget == target && slices.Equal(s.lastRunning, running) && maps.Equal(s.lastInFlight, inFlight) {
		return s.lastEvict
	}
	evict := s.evictionFor(target, running, inFlight)
	s.lastTarget = target
	s.lastRunning = slices.Clone(running)
	s.lastInFlight = maps.Clone(inFlight)
	s.lastEvict = evict
	s.lastValid = true
	return evict
}

// evictionFor minimizes total cost, eviction count, then sorted IDs among idle
// models if they can free enough capacity, or all resident models otherwise.
// A feasible greedy seed keeps the decision safe if the search budget runs out.
func (s *capacitySwapper) evictionFor(target string, running []string, inFlight map[string]int) []string {
	s.searchNodes, s.searchLimited = 0, false
	pools := slices.Sorted(maps.Keys(s.capacity.Pools))
	totals := make([]int64, len(pools))
	need := make([]int64, len(pools))
	for p, pool := range pools {
		totals[p] = s.capacity.Pools[pool]
		need[p] = s.capacityMin(target, pool)
	}
	ids := slices.Clone(running)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	var candidates []string
	var usage [][]int64
	var idleCapacity []int64
	if len(inFlight) > 0 {
		idleCapacity = make([]int64, len(pools))
	}
	for _, id := range ids {
		if id == target {
			continue
		}
		candidates = append(candidates, id)
		vector := make([]int64, len(pools))
		for p, pool := range pools {
			vector[p] = s.capacityMin(id, pool)
		}
		usage = append(usage, vector)
		for p, amount := range vector {
			need[p] += amount
		}
		if idleCapacity != nil && inFlight[id] <= 0 {
			for p, amount := range vector {
				idleCapacity[p] += amount
			}
		}
	}
	fits := func(freed []int64) bool {
		for p := range need {
			if freed[p] < need[p] {
				return false
			}
		}
		return true
	}
	for p := range need {
		need[p] -= totals[p]
	}
	if fits(make([]int64, len(totals))) {
		return nil
	}
	if idleCapacity != nil && fits(idleCapacity) {
		idleCandidates, idleUsage := candidates[:0], usage[:0]
		for i, id := range candidates {
			if inFlight[id] <= 0 {
				idleCandidates = append(idleCandidates, id)
				idleUsage = append(idleUsage, usage[i])
			}
		}
		candidates, usage = idleCandidates, idleUsage
	}
	// Suffix sums also bound feasibility without overflowing validated totals.
	suffix := make([][]int64, len(candidates)+1)
	suffix[len(candidates)] = make([]int64, len(totals))
	for i := len(candidates) - 1; i >= 0; i-- {
		suffix[i] = slices.Clone(suffix[i+1])
		for p, amount := range usage[i] {
			suffix[i][p] += amount
		}
	}
	// Start by evicting all candidates, then retain expensive models whenever
	// possible. Deterministic ordering makes budget-limited results repeatable.
	order := make([]int, len(candidates))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		ca, cb := s.models[candidates[a]].EvictCost, s.models[candidates[b]].EvictCost
		if ca > cb {
			return -1
		}
		if ca < cb {
			return 1
		}
		return a - b
	})
	freed := slices.Clone(suffix[0])
	selected := make([]bool, len(candidates))
	for i := range selected {
		selected[i] = true
	}
	for _, i := range order {
		for p, amount := range usage[i] {
			freed[p] -= amount
		}
		if fits(freed) {
			selected[i] = false
		} else {
			for p, amount := range usage[i] {
				freed[p] += amount
			}
		}
	}
	var best []string
	var bestCost int64
	for i, id := range candidates {
		if selected[i] {
			best = append(best, id)
			bestCost += s.models[id].EvictCost
		}
	}
	limit := s.searchLimit
	if limit <= 0 {
		limit = 100000
	}
	clear(freed)
	chosen := make([]string, 0, len(candidates))
	var search func(int, int64)
	search = func(i int, cost int64) {
		if s.searchNodes >= limit {
			s.searchLimited = true
			return
		}
		s.searchNodes++
		if fits(freed) {
			if cost < bestCost || cost == bestCost && (len(chosen) < len(best) || len(chosen) == len(best) && slices.Compare(chosen, best) < 0) {
				best = slices.Clone(chosen)
				bestCost = cost
			}
			return
		}
		// Equal costs can still improve count or IDs, especially when costs
		// default to zero. An infeasible partial set needs at least one more
		// victim, so it cannot improve a same-cost set of this size or smaller.
		if i == len(candidates) || cost > bestCost || cost == bestCost && len(chosen) >= len(best) {
			return
		}
		for p := range need {
			if freed[p]+suffix[i][p] < need[p] {
				return
			}
		}
		chosen = append(chosen, candidates[i])
		for p, amount := range usage[i] {
			freed[p] += amount
		}
		search(i+1, cost+s.models[candidates[i]].EvictCost)
		for p, amount := range usage[i] {
			freed[p] -= amount
		}
		chosen = chosen[:len(chosen)-1]
		search(i+1, cost)
	}
	search(0, 0)
	if s.searchLimited {
		// A cheaper result found before the cutoff can still contain redundant
		// zero-cost victims. Retain each removable model even if the search
		// did not have time to improve the eviction-count tie breaker.
		clear(freed)
		for _, id := range best {
			for p, pool := range pools {
				freed[p] += s.capacityMin(id, pool)
			}
		}
		for i := len(best) - 1; i >= 0; i-- {
			model := s.models[best[i]]
			for p, pool := range pools {
				freed[p] -= model.Capacities[pool].Min
			}
			if fits(freed) {
				best = slices.Delete(best, i, i+1)
			} else {
				for p, pool := range pools {
					freed[p] += model.Capacities[pool].Min
				}
			}
		}
	}
	return best
}

// OnSwapStart logs the cached eviction plan when the scheduler begins a swap.
func (s *capacitySwapper) OnSwapStart(target string, running []string, inFlight map[string]int) {
	evict := s.EvictionFor(target, running, inFlight)
	if len(evict) > 0 {
		s.logger.Infof("capacity: model=%s evict=%v pools=%v search_nodes=%d search_limited=%t", target, evict, s.capacity.Pools, s.searchNodes, s.searchLimited)
	}
}

func (s *capacitySwapper) capacityMin(modelID, pool string) int64 {
	return s.models[modelID].Capacities[pool].Min
}

func (s *capacitySwapper) capacityMax(modelID, pool string) int64 {
	return s.models[modelID].Capacities[pool].Max
}

func (s *capacitySwapper) ensureStateLocked() {
	if s.current == nil {
		s.current = make(map[string]map[string]int64)
	}
	if s.pending == nil {
		s.pending = make(map[string]map[string]int64)
	}
	if s.contention == nil {
		s.contention = make(map[string]*contentionState)
	}
}

func (s *capacitySwapper) nowFunc() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

func (s *capacitySwapper) scheduleTimer(d time.Duration, fn func()) func() {
	if s.schedule != nil {
		return s.schedule(d, fn)
	}
	timer := time.AfterFunc(d, fn)
	return func() { timer.Stop() }
}

// effectiveLocked returns the capacity a resident model is using or is
// currently being resized to.
func (s *capacitySwapper) effectiveLocked(modelID, pool string) int64 {
	if pending, ok := s.pending[modelID]; ok {
		if value, ok := pending[pool]; ok {
			return value
		}
	}
	if current, ok := s.current[modelID]; ok {
		if value, ok := current[pool]; ok {
			return value
		}
	}
	return s.capacityMin(modelID, pool)
}

func (s *capacitySwapper) hasPendingLocked(modelID, pool string) bool {
	pending, ok := s.pending[modelID]
	if !ok {
		return false
	}
	_, ok = pending[pool]
	return ok
}

func (s *capacitySwapper) sumEffectiveLocked(pool string) int64 {
	var total int64
	for id := range s.current {
		total += s.effectiveLocked(id, pool)
	}
	return total
}

// reserveLocked records an in-flight resize target and returns the operation
// the router must execute. A model/pool with an in-flight resize is left alone
// until that command completes.
func (s *capacitySwapper) reserveLocked(modelID, pool string, to int64) (scheduler.ResizeOp, bool) {
	if s.stateStopped || s.hasPendingLocked(modelID, pool) {
		return scheduler.ResizeOp{}, false
	}
	from := s.effectiveLocked(modelID, pool)
	if from == to {
		return scheduler.ResizeOp{}, false
	}
	if s.pending[modelID] == nil {
		s.pending[modelID] = make(map[string]int64)
	}
	s.pending[modelID][pool] = to
	return scheduler.ResizeOp{Model: modelID, Pool: pool, From: from, To: to}, true
}

func (s *capacitySwapper) cancelContentionLocked(lower string) {
	if c, ok := s.contention[lower]; ok {
		if c.cancel != nil {
			c.cancel()
		}
		delete(s.contention, lower)
	}
}

func (s *capacitySwapper) removeResidentLocked(modelID string) {
	delete(s.current, modelID)
	delete(s.pending, modelID)
	s.cancelContentionLocked(modelID)
	for _, c := range s.contention {
		delete(c.higher, modelID)
	}
	for lower, c := range s.contention {
		if len(c.higher) == 0 {
			s.cancelContentionLocked(lower)
		}
	}
}

// syncLocked reconciles tracked capacities with the scheduler's resident set.
// Models in evict are about to stop and are treated as already gone.
func (s *capacitySwapper) syncLocked(target string, running, evict []string) {
	residents := make(map[string]bool, len(running)+1)
	for _, id := range running {
		residents[id] = true
	}
	for _, id := range evict {
		delete(residents, id)
	}
	if target != "" {
		// A starting target is not in the process snapshot yet, and a ready
		// target must be tracked even if a caller passes a stale snapshot.
		residents[target] = true
	}

	for id := range s.current {
		if !residents[id] {
			s.removeResidentLocked(id)
		}
	}
	for id := range s.pending {
		if !residents[id] {
			delete(s.pending, id)
		}
	}
	for lower, c := range s.contention {
		for higher := range c.higher {
			if !residents[higher] {
				delete(c.higher, higher)
			}
		}
		if len(c.higher) == 0 {
			s.cancelContentionLocked(lower)
		}
	}
	for id := range residents {
		if s.current[id] == nil {
			s.current[id] = make(map[string]int64, len(s.capacity.Pools))
		}
		for pool := range s.capacity.Pools {
			if _, ok := s.current[id][pool]; !ok {
				s.current[id][pool] = s.capacityMin(id, pool)
			}
		}
	}
}

// priorityOrderLocked returns resident IDs in allocation priority order:
// higher evict_cost wins, then model ID ascending for deterministic ties.
func (s *capacitySwapper) priorityOrderLocked(residents map[string]bool) []string {
	ids := make([]string, 0, len(residents))
	for id := range residents {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		ci, cj := s.models[ids[i]].EvictCost, s.models[ids[j]].EvictCost
		if ci != cj {
			return ci > cj
		}
		return ids[i] < ids[j]
	})
	return ids
}

// allocationLocked computes each resident's desired capacity in every pool.
// Every resident is guaranteed min; priority order then fills each model up to
// max until the pool is exhausted.
func (s *capacitySwapper) allocationLocked(residents map[string]bool, pools []string) map[string]map[string]int64 {
	desired := make(map[string]map[string]int64, len(residents))
	for id := range residents {
		desired[id] = make(map[string]int64, len(pools))
	}
	order := s.priorityOrderLocked(residents)
	for _, pool := range pools {
		remaining := s.capacity.Pools[pool]
		fixed := make(map[string]bool, len(residents))
		for id := range residents {
			if pending, ok := s.pending[id]; ok {
				if value, ok := pending[pool]; ok {
					// An in-flight resize fixes this model's allocation until it
					// completes; allocate other models around it.
					desired[id][pool] = value
					remaining -= value
					fixed[id] = true
					continue
				}
			}
			minimum := s.capacityMin(id, pool)
			desired[id][pool] = minimum
			remaining -= minimum
		}
		if remaining < 0 {
			remaining = 0
		}
		for _, id := range order {
			if remaining <= 0 {
				break
			}
			if fixed[id] {
				continue
			}
			room := s.capacityMax(id, pool) - desired[id][pool]
			if room <= 0 {
				continue
			}
			add := min(room, remaining)
			desired[id][pool] += add
			remaining -= add
		}
	}
	return desired
}

// planAdjustmentsLocked compares current capacities with desired allocations.
// Existing residents get resize ops; newTarget starts directly at its
// allocation without a resize command.
func (s *capacitySwapper) planAdjustmentsLocked(desired map[string]map[string]int64, newTarget string, pools []string) scheduler.ResizePlan {
	plan := scheduler.ResizePlan{}
	ids := slices.Sorted(maps.Keys(desired))
	for _, id := range ids {
		for _, pool := range pools {
			want := desired[id][pool]
			if id == newTarget {
				s.setCurrentLocked(id, pool, want)
				continue
			}
			if s.hasPendingLocked(id, pool) {
				continue
			}
			have := s.effectiveLocked(id, pool)
			if have == want {
				continue
			}
			op, ok := s.reserveLocked(id, pool, want)
			if !ok {
				continue
			}
			if want < have {
				plan.Before = append(plan.Before, op)
			} else {
				plan.After = append(plan.After, op)
			}
		}
	}
	return plan
}

func (s *capacitySwapper) setCurrentLocked(modelID, pool string, value int64) {
	if s.current[modelID] == nil {
		s.current[modelID] = make(map[string]int64, len(s.capacity.Pools))
	}
	s.current[modelID][pool] = value
}

func (s *capacitySwapper) residentSetLocked() map[string]bool {
	residents := make(map[string]bool, len(s.current))
	for id := range s.current {
		residents[id] = true
	}
	return residents
}

// pruneContentionLocked removes timers whose higher-cost model no longer
// contends, such as after a capacity change gives that model its max.
func (s *capacitySwapper) pruneContentionLocked(pools []string) {
	for lower, c := range s.contention {
		for higher := range c.higher {
			if _, ok := s.current[higher]; !ok {
				delete(c.higher, higher)
				continue
			}
			contends := false
			for _, pool := range pools {
				if s.effectiveLocked(higher, pool) < s.capacityMax(higher, pool) &&
					s.effectiveLocked(lower, pool) > 0 {
					contends = true
					break
				}
			}
			if !contends {
				delete(c.higher, higher)
			}
		}
		if len(c.higher) == 0 {
			s.cancelContentionLocked(lower)
		}
	}
}

// PlanFor computes capacity changes for a request to target. A starting
// target starts at its maximum available allocation; existing residents are
// resized before it loads. Normal requests only refresh contention timers and
// retry any allocation that was not applied yet.
func (s *capacitySwapper) PlanFor(target string, running []string, _ map[string]int, evict []string, starting bool) scheduler.ResizePlan {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	s.ensureStateLocked()
	s.syncLocked(target, running, evict)
	pools := slices.Sorted(maps.Keys(s.capacity.Pools))
	newTarget := ""
	if starting {
		newTarget = target
		delete(s.pending, target)
	}
	desired := s.allocationLocked(s.residentSetLocked(), pools)
	plan := s.planAdjustmentsLocked(desired, newTarget, pools)
	s.pruneContentionLocked(pools)
	s.updateContentionLocked(target, pools)
	return plan
}

// Rebalance recomputes allocations for the current resident set after
// capacity is released, growing remaining models up to their new allocation.
func (s *capacitySwapper) Rebalance(running, evict []string) scheduler.ResizePlan {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	s.ensureStateLocked()
	s.syncLocked("", running, evict)
	pools := slices.Sorted(maps.Keys(s.capacity.Pools))
	desired := s.allocationLocked(s.residentSetLocked(), pools)
	plan := s.planAdjustmentsLocked(desired, "", pools)
	s.pruneContentionLocked(pools)
	return plan
}

func (s *capacitySwapper) updateContentionLocked(target string, pools []string) {
	candidates := make(map[string]bool)
	targetCost := s.models[target].EvictCost
	for id := range s.current {
		if id == target || s.models[id].EvictCost >= targetCost {
			continue
		}
		for _, pool := range pools {
			if s.effectiveLocked(target, pool) < s.capacityMax(target, pool) &&
				s.effectiveLocked(id, pool) > 0 {
				candidates[id] = true
				break
			}
		}
	}

	for lower, c := range s.contention {
		if _, ok := c.higher[target]; !ok {
			continue
		}
		if candidates[lower] && s.models[lower].ContentionTTL > 0 {
			continue
		}
		delete(c.higher, target)
		if len(c.higher) == 0 {
			s.cancelContentionLocked(lower)
		}
	}

	for lower := range candidates {
		ttl := s.models[lower].ContentionTTL
		if ttl <= 0 || s.stateStopped {
			continue
		}
		c := s.contention[lower]
		if c == nil {
			duration := time.Duration(ttl) * time.Second
			c = &contentionState{
				higher:   make(map[string]struct{}),
				deadline: s.nowFunc().Add(duration),
			}
			s.contention[lower] = c
			lower := lower
			c.cancel = s.scheduleTimer(duration, func() {
				s.expireContention(lower, c)
			})
		}
		c.higher[target] = struct{}{}
	}
}

func (s *capacitySwapper) expireContention(lower string, expected *contentionState) {
	s.stateMu.Lock()
	if s.stateStopped {
		s.stateMu.Unlock()
		return
	}
	c, ok := s.contention[lower]
	if !ok || c != expected {
		s.stateMu.Unlock()
		return
	}
	if remaining := c.deadline.Sub(s.nowFunc()); remaining > 0 {
		lower := lower
		c.cancel = s.scheduleTimer(remaining, func() {
			s.expireContention(lower, c)
		})
		s.stateMu.Unlock()
		return
	}
	if _, resident := s.current[lower]; !resident {
		delete(s.contention, lower)
		s.stateMu.Unlock()
		return
	}
	delete(s.contention, lower)
	callback := s.onExpire
	s.stateMu.Unlock()
	if callback != nil {
		callback(lower)
	}
}

// ResizeDone records the result of executing a resize command. Success moves
// the model's current capacity to the target; failure leaves it at the old
// value so a later request can retry.
func (s *capacitySwapper) ResizeDone(op scheduler.ResizeOp, err error) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if pending, ok := s.pending[op.Model]; ok {
		if pending[op.Pool] == op.To {
			delete(pending, op.Pool)
			if len(pending) == 0 {
				delete(s.pending, op.Model)
			}
		}
	}
	if err != nil {
		return
	}
	if current, ok := s.current[op.Model]; ok {
		if _, ok := current[op.Pool]; ok {
			current[op.Pool] = op.To
		}
	}
}

// OnSwapDone drops a failed target's reserved capacity.
func (s *capacitySwapper) OnSwapDone(target string, err error) {
	if err == nil {
		return
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	s.ensureStateLocked()
	s.removeResidentLocked(target)
}

// OnUnload drops capacities for models that were explicitly unloaded.
func (s *capacitySwapper) OnUnload(targets []string) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	s.ensureStateLocked()
	for _, id := range targets {
		s.removeResidentLocked(id)
	}
}

// SetOnContentionExpired installs the callback that unloads a model whose
// contention timer fired.
func (s *capacitySwapper) SetOnContentionExpired(fn func(modelID string)) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	s.onExpire = fn
}

// stopTimers cancels contention timers at router shutdown.
func (s *capacitySwapper) stopTimers() {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	s.stateStopped = true
	for lower, c := range s.contention {
		if c.cancel != nil {
			c.cancel()
		}
		delete(s.contention, lower)
	}
}
