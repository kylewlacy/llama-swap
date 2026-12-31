package router

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mostlygeek/llama-swap/internal/config"
	"github.com/mostlygeek/llama-swap/internal/event"
	"github.com/mostlygeek/llama-swap/internal/logmon"
	"github.com/mostlygeek/llama-swap/internal/process"
	"github.com/mostlygeek/llama-swap/internal/router/scheduler"
	"github.com/mostlygeek/llama-swap/internal/swaputil"
	"github.com/stretchr/testify/require"
)

// newCapacityPlanner builds a single-pool planner for focused scheduling tests.
func newCapacityPlanner(total int64, usage map[string]int64, costs map[string]int64) *capacitySwapper {
	models := make(map[string]config.ModelConfig, len(usage))
	for id, amount := range usage {
		models[id] = config.ModelConfig{Capacities: map[string]config.CapacitySpec{"ram": {Min: amount, Max: amount}}, EvictCost: costs[id]}
	}
	return &capacitySwapper{capacity: &config.CapacityConfig{Pools: map[string]int64{"ram": total}}, models: models, logger: logmon.NewWriter(io.Discard)}
}

type fakeResizeTimer struct {
	fn       func()
	canceled bool
}

type fakeResizeTimers struct {
	now    time.Time
	timers []*fakeResizeTimer
}

func (f *fakeResizeTimers) schedule(_ time.Duration, fn func()) func() {
	timer := &fakeResizeTimer{fn: fn}
	f.timers = append(f.timers, timer)
	return func() { timer.canceled = true }
}

func newResizePlanner(total int64, models map[string]config.ModelConfig) (*capacitySwapper, *fakeResizeTimers) {
	timers := &fakeResizeTimers{now: time.Unix(1000, 0)}
	planner := &capacitySwapper{
		capacity: &config.CapacityConfig{Pools: map[string]int64{"ram": total}},
		models:   models,
		logger:   logmon.NewWriter(io.Discard),
		now:      func() time.Time { return timers.now },
		schedule: timers.schedule,
	}
	return planner, timers
}

func resizeModel(cost, min, max int64, contentionTTL int) config.ModelConfig {
	return config.ModelConfig{
		EvictCost:     cost,
		ContentionTTL: contentionTTL,
		Capacities:    map[string]config.CapacitySpec{"ram": {Min: min, Max: max}},
		Resize:        map[string]config.ResizeConfig{"ram": {ResizeCmd: "resize"}},
	}
}

func applyResizePlan(t *testing.T, planner *capacitySwapper, plan scheduler.ResizePlan) {
	t.Helper()
	for _, op := range append(append([]scheduler.ResizeOp(nil), plan.Before...), plan.After...) {
		planner.ResizeDone(op, nil)
	}
}

// TestCapacity_EvictionFor checks feasibility, manual costs, and deterministic
// ties without allowing the planner to mutate the scheduler's snapshot.
func TestCapacity_EvictionFor(t *testing.T) {
	for _, tc := range []struct {
		name          string
		total         int64
		usage, costs  map[string]int64
		running, want []string
	}{
		{"empty", 10, map[string]int64{"x": 10}, nil, nil, nil},
		{"below total regardless of cost", 10, map[string]int64{"a": 2, "x": 3}, map[string]int64{"a": 1, "x": 100}, []string{"a"}, nil},
		{"exact total", 10, map[string]int64{"a": 4, "x": 6}, nil, []string{"a"}, nil},
		{"already resident", 10, map[string]int64{"a": 4, "x": 6}, nil, []string{"x", "a"}, nil},
		{"single", 10, map[string]int64{"a": 8, "x": 6}, nil, []string{"a"}, []string{"a"}},
		{"multiple", 10, map[string]int64{"a": 4, "b": 4, "x": 9}, nil, []string{"b", "a"}, []string{"a", "b"}},
		// A alone cannot free enough capacity. B alone is the cheapest solution.
		{"complete solution", 10, map[string]int64{"a": 2, "b": 8, "x": 7}, map[string]int64{"a": 100, "b": 1}, []string{"a", "b"}, []string{"b"}},
		{"retain expensive model", 10, map[string]int64{"a": 4, "b": 6, "x": 4}, map[string]int64{"a": 1, "b": 10}, []string{"a", "b"}, []string{"a"}},
		{"cheapest requires multiple models", 20, map[string]int64{"a": 10, "b": 5, "c": 5, "x": 10}, map[string]int64{"a": 100, "b": 1, "c": 1}, []string{"a", "b", "c"}, []string{"b", "c"}},
		{"equal cost prefers fewer models", 20, map[string]int64{"a": 5, "b": 5, "c": 10, "x": 10}, map[string]int64{"a": 1, "b": 1, "c": 2}, []string{"a", "b", "c"}, []string{"c"}},
		{"tie IDs", 10, map[string]int64{"a": 5, "b": 5, "x": 5}, nil, []string{"b", "a"}, []string{"a"}},
		{"zero cost prefers fewer models", 20, map[string]int64{"a": 5, "b": 5, "c": 10, "x": 10}, nil, []string{"a", "b", "c"}, []string{"c"}},
		{"retain utility with mandatory large victim", 110, map[string]int64{"a": 1, "b": 100, "x": 50}, nil, []string{"a", "b"}, []string{"b"}},
		{"manual workload preference", 110, map[string]int64{"utility": 1, "llm": 50, "embeddings": 50, "x": 50}, map[string]int64{"llm": 50, "embeddings": 10}, []string{"utility", "llm", "embeddings"}, []string{"embeddings"}},
		{"zero usage resident", 10, map[string]int64{"a": 0, "b": 10, "x": 10}, nil, []string{"a", "b"}, []string{"b"}},
		{"zero usage target", 10, map[string]int64{"a": 10, "x": 0}, nil, []string{"a"}, nil},
		{"large cost", 10, map[string]int64{"a": 5, "b": 5, "x": 5}, map[string]int64{"b": 9223372036854775805}, []string{"a", "b"}, []string{"a"}},
		{"maximum total", 9223372036854775807, map[string]int64{"a": 9223372036854775806, "x": 1}, nil, []string{"a"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newCapacityPlanner(tc.total, tc.usage, tc.costs)
			original := slices.Clone(tc.running)
			require.Equal(t, tc.want, s.EvictionFor("x", tc.running, nil))
			require.Equal(t, original, tc.running, "must not mutate scheduler snapshot")
			slices.Reverse(tc.running)
			require.Equal(t, tc.want, s.EvictionFor("x", tc.running, nil))
		})
	}
}

// TestCapacity_DecisionCache verifies decision reuse for logging and invalidation
// when either the target or the resident snapshot changes.
func TestCapacity_DecisionCache(t *testing.T) {
	s := newCapacityPlanner(10, map[string]int64{"a": 6, "b": 4, "x": 6, "y": 4}, map[string]int64{"a": 2, "x": 2})
	var logs bytes.Buffer
	s.logger = logmon.NewWriter(&logs)
	running := []string{"a", "b"}
	evict := s.EvictionFor("x", running, nil)
	require.Equal(t, []string{"a"}, evict)

	// An equal snapshot must reuse the search result without allocating.
	snapshot := slices.Clone(running)
	require.Zero(t, testing.AllocsPerRun(10, func() {
		s.EvictionFor("x", snapshot, nil)
	}))
	s.OnSwapStart("x", snapshot, nil)
	require.Contains(t, logs.String(), "capacity: model=x evict=[a] pools=map[ram:10]")
	require.Same(t, &evict[0], &s.lastEvict[0])

	// A different target needs a new decision even with the same residents.
	require.Equal(t, []string{"b"}, s.EvictionFor("y", running, nil))

	// The scheduler can reuse its input slice. The cache must own its snapshot.
	running[1] = "x"
	require.Equal(t, []string{"a", "b"}, s.lastRunning)
	require.Equal(t, []string{"a"}, s.EvictionFor("y", running, nil))

	// Cache empty decisions too; logging must not repeat their search.
	running = []string{"b"}
	require.Empty(t, s.EvictionFor("y", running, nil))
	require.Zero(t, testing.AllocsPerRun(10, func() {
		s.OnSwapStart("y", running, nil)
	}))
	// An empty decision must not hide a later change in residents.
	require.Equal(t, []string{"a"}, s.EvictionFor("y", []string{"a", "x"}, nil))

	running = []string{"a", "b"}
	inFlight := map[string]int{"a": 1}
	require.Equal(t, []string{"b"}, s.EvictionFor("y", running, inFlight))
	inFlight["b"] = 1
	delete(inFlight, "a")
	require.Equal(t, []string{"a"}, s.EvictionFor("y", running, inFlight))
	s.OnSwapStart("y", running, inFlight)
	require.Contains(t, logs.String(), "capacity: model=y evict=[a] pools=map[ram:10]")
}

// TestCapacity_UnloadAndRestart checks that eviction and explicit unload release
// capacity while retained models continue serving without restarting.
func TestCapacity_UnloadAndRestart(t *testing.T) {
	a, b, c := newFakeProcess("a"), newFakeProcess("b"), newFakeProcess("c")
	a.autoReady, b.autoReady, c.autoReady = true, true, true
	r := newTestBase(t, map[string]process.Process{"a": a, "b": b, "c": c}, newCapacityPlanner(10, map[string]int64{"a": 4, "b": 6, "c": 6}, map[string]int64{"a": 100}))
	for _, id := range []string{"a", "b", "a", "c"} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, newRequest(id))
		require.Equal(t, 200, w.Code)
	}
	require.Equal(t, process.StateReady, a.State())
	require.Equal(t, int32(0), a.stopCalls.Load())
	require.Equal(t, process.StateStopped, b.State())
	require.Equal(t, process.StateReady, c.State())
	r.Unload(0, "c")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, newRequest("b"))
	require.Equal(t, 200, w.Code)
	require.Equal(t, process.StateReady, b.State())
	require.Equal(t, int32(0), a.stopCalls.Load())
}

// BenchmarkCapacity_EvictionFor measures uncached planning as residency grows.
func BenchmarkCapacity_EvictionFor(b *testing.B) {
	for _, n := range []int{8, 16, 24} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			usage := map[string]int64{"x": int64(n / 2)}
			var running []string
			for i := 0; i < n; i++ {
				id := fmt.Sprintf("m%02d", i)
				running = append(running, id)
				usage[id] = 1
			}
			s := newCapacityPlanner(int64(n), usage, nil)
			b.ReportAllocs()
			for b.Loop() {
				// Measure the search rather than repeated cache hits.
				s.evictionFor("x", running, nil)
			}
		})
	}
}

// TestCapacity_PendingStartsAndBusyEviction checks that pending starts reserve
// capacity and that eviction waits for a chosen victim's active request to end.
func TestCapacity_PendingStartsAndBusyEviction(t *testing.T) {
	a, b, c := newFakeProcess("a"), newFakeProcess("b"), newFakeProcess("c")
	a.serveBlock = make(chan struct{})
	c.autoReady = true
	r := newTestBase(t, map[string]process.Process{"a": a, "b": b, "c": c}, newCapacityPlanner(10, map[string]int64{"a": 5, "b": 3, "c": 7}, nil))
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(a.serveBlock) }) })
	request := func(id string) <-chan int {
		done := make(chan int, 1)
		go func() { w := httptest.NewRecorder(); r.ServeHTTP(w, newRequest(id)); done <- w.Code }()
		return done
	}
	adone := request("a")
	waitProcessed(t, r.testProcessed, 1)
	waitSignal(t, a.runStarted, "a start")
	bdone := request("b")
	waitProcessed(t, r.testProcessed, 1)
	waitSignal(t, b.runStarted, "b start")
	cdone := request("c")
	waitProcessed(t, r.testProcessed, 1)
	require.Zero(t, c.runCalls.Load(), "pending starts consume capacity")
	a.markReady()
	waitProcessed(t, r.testProcessed, 1)
	waitSignal(t, a.serveStarted, "a serving")
	b.markReady()
	waitProcessed(t, r.testProcessed, 1)
	require.Zero(t, a.stopCalls.Load(), "busy victim must finish before eviction")
	require.Zero(t, c.runCalls.Load())
	release.Do(func() { close(a.serveBlock) })
	for _, done := range []<-chan int{adone, bdone, cdone} {
		select {
		case code := <-done:
			require.Equal(t, 200, code)
		case <-t.Context().Done():
			t.Fatal("request did not complete")
		}
	}
	require.Equal(t, process.StateStopped, a.State())
	require.Equal(t, process.StateReady, b.State())
	require.Equal(t, process.StateReady, c.State())
	require.False(t, a.stoppedWhileServing.Load())
}

func TestCapacity_PrefersIdleEviction(t *testing.T) {
	a, b, c := newFakeProcess("a"), newFakeProcess("b"), newFakeProcess("c")
	a.markReady()
	b.markReady()
	c.autoReady = true
	a.serveBlock = make(chan struct{})
	planner := newCapacityPlanner(10, map[string]int64{"a": 4, "b": 4, "c": 4}, map[string]int64{"b": 10})
	r := newTestBase(t, map[string]process.Process{"a": a, "b": b, "c": c}, planner)
	defer close(a.serveBlock)

	go r.ServeHTTP(httptest.NewRecorder(), newRequest("a"))
	waitSignal(t, a.serveStarted, "a serving")

	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		r.ServeHTTP(w, newRequest("c"))
		close(done)
	}()
	waitSignal(t, done, "c served while a remains busy")
	require.Equal(t, 200, w.Code)
	require.Equal(t, process.StateReady, a.State())
	require.Equal(t, process.StateStopped, b.State())
}

// TestCapacity_NewRejectsInvalidBudget checks constructor validation for callers
// that supply configuration directly instead of using the config loader.
func TestCapacity_NewRejectsInvalidBudget(t *testing.T) {
	_, err := NewCapacity(config.Config{}, logmon.NewGroup(io.Discard, true, true, true))
	require.ErrorContains(t, err, "capacity configuration is required")
}

// TestCapacity_Pools checks independent and overlapping resource constraints,
// counting each model's eviction cost once across all pools it consumes.
func TestCapacity_Pools(t *testing.T) {
	model := func(cost, ram, gpu0, gpu1 int64) config.ModelConfig {
		return config.ModelConfig{EvictCost: cost, Capacities: map[string]config.CapacitySpec{
			"ram": {Min: ram, Max: ram}, "gpu0": {Min: gpu0, Max: gpu0}, "gpu1": {Min: gpu1, Max: gpu1},
		}}
	}
	for _, tc := range []struct {
		name          string
		models        map[string]config.ModelConfig
		running, want []string
	}{
		{"disjoint", map[string]config.ModelConfig{"a": model(0, 0, 10, 0), "x": model(0, 0, 0, 10)}, []string{"a"}, nil},
		{"shared cost counted once", map[string]config.ModelConfig{"a": model(3, 5, 5, 0), "b": model(2, 5, 0, 0), "c": model(2, 0, 5, 0), "x": model(0, 5, 5, 0)}, []string{"c", "a", "b"}, []string{"a"}},
		{"independent deficits", map[string]config.ModelConfig{"a": model(0, 10, 0, 0), "b": model(0, 0, 10, 0), "c": model(0, 0, 0, 10), "x": model(0, 1, 1, 0)}, []string{"a", "b", "c"}, []string{"a", "b"}},
		{"undeclared target", map[string]config.ModelConfig{"a": model(0, 10, 10, 10), "x": {}}, []string{"a"}, nil},
		{"undeclared resident", map[string]config.ModelConfig{"a": {}, "x": model(0, 10, 10, 10)}, []string{"a"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &capacitySwapper{capacity: &config.CapacityConfig{Pools: map[string]int64{"ram": 10, "gpu0": 10, "gpu1": 10}}, models: tc.models}
			require.NoError(t, config.ValidateCapacity(s.capacity, tc.models))
			require.Equal(t, tc.want, s.EvictionFor("x", tc.running, nil))
		})
	}
}

// TestCapacity_ExhaustiveOracle compares planning with independent subset
// enumeration and checks feasible, irredundant results under search cutoffs.
func TestCapacity_ExhaustiveOracle(t *testing.T) {
	for _, poolCount := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d pools", poolCount), func(t *testing.T) {
			rng := rand.New(rand.NewSource(319))
			pools := map[string]int64{}
			for p := 0; p < poolCount; p++ {
				pools[fmt.Sprint(p)] = 10
			}
			for trial := 0; trial < 400; trial++ {
				models := map[string]config.ModelConfig{}
				var running []string
				for i := 0; i < 9; i++ {
					id := fmt.Sprintf("m%d", i)
					if i == 8 {
						id = "x"
					} else {
						running = append(running, id)
					}
					amounts := map[string]config.CapacitySpec{}
					for p := 0; p < poolCount; p++ {
						amount := int64(rng.Intn(5))
						amounts[fmt.Sprint(p)] = config.CapacitySpec{Min: amount, Max: amount}
					}
					models[id] = config.ModelConfig{EvictCost: int64(rng.Intn(7)), Capacities: amounts}
					if trial%3 == 0 {
						model := models[id]
						model.EvictCost = 0
						models[id] = model
					}
				}
				s := &capacitySwapper{capacity: &config.CapacityConfig{Pools: pools}, models: models}
				require.NoError(t, config.ValidateCapacity(s.capacity, models))
				inFlight := make(map[string]int)
				for i, id := range running {
					if (trial+i)%3 == 0 {
						inFlight[id] = 1
					}
				}
				evictsBusy := func(evict []string) bool {
					return slices.ContainsFunc(evict, func(id string) bool { return inFlight[id] > 0 })
				}
				fits := func(evict []string) bool {
					for pool, total := range s.capacity.Pools {
						used := models["x"].Capacities[pool].Min
						for _, id := range running {
							if !slices.Contains(evict, id) {
								used += models[id].Capacities[pool].Min
							}
						}
						if used > total {
							return false
						}
					}
					return true
				}
				var want []string
				var bestCost int64
				var bestEvictsBusy bool
				found := false
				for mask := 0; mask < 1<<len(running); mask++ {
					var evict []string
					var cost int64
					for i, id := range running {
						if mask&(1<<i) != 0 {
							evict = append(evict, id)
							cost += models[id].EvictCost
						}
					}
					if !fits(evict) {
						continue
					}
					busy := evictsBusy(evict)
					if found && busy && !bestEvictsBusy {
						continue
					}
					if !found || busy != bestEvictsBusy || cost < bestCost || cost == bestCost && (len(evict) < len(want) || len(evict) == len(want) && slices.Compare(evict, want) < 0) {
						want, bestCost, bestEvictsBusy, found = evict, cost, busy, true
					}
				}
				require.Equal(t, want, s.EvictionFor("x", running, inFlight), "trial %d", trial)
				require.False(t, s.searchLimited)
				// Exhausting the node budget still returns a feasible, deterministic
				// plan with no victim that could simply have been retained.
				for _, limit := range []int{1, 3, 17} {
					s.searchLimit = limit
					s.lastValid = false
					actual := s.EvictionFor("x", running, inFlight)
					require.True(t, fits(actual), "fallback trial %d", trial)
					require.Equal(t, bestEvictsBusy, evictsBusy(actual), "fallback trial %d", trial)
					require.LessOrEqual(t, s.searchNodes, limit)
					for i := range actual {
						without := append(slices.Clone(actual[:i]), actual[i+1:]...)
						require.False(t, fits(without), "redundant fallback victim in trial %d", trial)
					}
					s.lastValid = false
					slices.Reverse(running)
					require.Equal(t, actual, s.EvictionFor("x", running, inFlight))
				}
			}
		})
	}
}

// TestCapacity_SearchCutoffRetainsRedundantVictim checks that a cheaper plan
// found before a cutoff does not evict a model that frees no needed resources.
func TestCapacity_SearchCutoffRetainsRedundantVictim(t *testing.T) {
	s := newCapacityPlanner(10, map[string]int64{"a": 0, "b": 6, "c": 2, "d": 2, "x": 4}, map[string]int64{"b": 6, "c": 4, "d": 4})
	// The greedy seed evicts C+D (cost 8). DFS first finds A+B (cost 6)
	// before the cutoff. A contributes nothing and must still be retained.
	s.searchLimit = 3
	require.Equal(t, []string{"b"}, s.EvictionFor("x", []string{"a", "b", "c", "d"}, nil))
	require.True(t, s.searchLimited)
}

// TestCapacity_Evictions checks the run-loop query against a real capacity
// planner, including costs from the model config.
func TestCapacity_Evictions(t *testing.T) {
	a, b, c := newFakeProcess("a"), newFakeProcess("b"), newFakeProcess("c")
	a.markReady()
	planner := newCapacityPlanner(10, map[string]int64{"a": 6, "b": 4, "c": 8}, map[string]int64{"a": 3})
	conf := config.Config{HealthCheckTimeout: 5, Models: planner.models}
	r := newTestBaseWithConfig(t, conf, map[string]process.Process{"a": a, "b": b, "c": c}, planner)

	got, err := r.Evictions(t.Context(), "a", "b", "c", "missing")
	require.NoError(t, err)
	require.Equal(t, map[string]Eviction{
		"a": {State: process.StateReady},
		"b": {State: process.StateStopped},
		"c": {Models: []string{"a"}, Cost: 3, State: process.StateStopped},
	}, got)

	require.NoError(t, r.Shutdown(time.Second))
	_, err = r.Evictions(t.Context(), "a")
	require.Error(t, err)
}

// TestCapacity_EvictionsJoinInFlightSwap checks that a target with a swap in
// flight reports no evictions: a request for it joins that swap, so the model
// the swap is already stopping must not be counted again.
func TestCapacity_EvictionsJoinInFlightSwap(t *testing.T) {
	a, b := newFakeProcess("a"), newFakeProcess("b")
	a.markReady()
	a.stopBlock = make(chan struct{})
	planner := newCapacityPlanner(10, map[string]int64{"a": 10, "b": 10}, map[string]int64{"a": 5})
	conf := config.Config{HealthCheckTimeout: 5, Models: planner.models}
	r := newTestBaseWithConfig(t, conf, map[string]process.Process{"a": a, "b": b}, planner)
	// Registered after the router so it runs before the router's Shutdown
	// cleanup, which would otherwise wait on the held stop.
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(a.stopBlock) }) })

	go func() { r.ServeHTTP(httptest.NewRecorder(), newRequest("b")) }()
	waitProcessed(t, r.testProcessed, 1)
	waitSignal(t, a.stopStarted, "a stopping")

	got, err := r.Evictions(t.Context(), "b")
	require.NoError(t, err)
	require.Equal(t, map[string]Eviction{"b": {State: process.StateStarting}}, got)
}

// TestCapacity_EvictionsHonorsContext checks that a caller is not stuck while
// the run loop is busy stopping processes for an unload.
func TestCapacity_EvictionsHonorsContext(t *testing.T) {
	a := newFakeProcess("a")
	a.markReady()
	a.stopBlock = make(chan struct{})
	planner := newCapacityPlanner(10, map[string]int64{"a": 4}, nil)
	conf := config.Config{HealthCheckTimeout: 5, Models: planner.models}
	r := newTestBaseWithConfig(t, conf, map[string]process.Process{"a": a}, planner)
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(a.stopBlock) }) })

	go r.Unload(time.Second, "a")
	waitSignal(t, a.stopStarted, "a stopping")

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := r.Evictions(ctx, "a")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	release.Do(func() { close(a.stopBlock) })
	waitProcessed(t, r.testProcessed, 1)
}

// TestCapacity_ResizePlan exercises event-driven ranged capacities: a loaded
// model starts at its maximum available allocation, new models shrink existing
// residents as needed, and released capacity grows remaining models.
func TestCapacity_ResizePlan(t *testing.T) {
	t.Run("starts alone at max without a resize", func(t *testing.T) {
		planner, _ := newResizePlanner(100, map[string]config.ModelConfig{
			"high": resizeModel(10, 20, 80, 0),
		})
		plan := planner.PlanFor("high", nil, nil, nil, true)
		require.True(t, plan.Empty())
		require.Equal(t, int64(80), planner.current["high"]["ram"])
		require.True(t, planner.PlanFor("high", []string{"high"}, nil, nil, false).Empty())
	})

	t.Run("new lower priority starts at maximum available", func(t *testing.T) {
		planner, _ := newResizePlanner(100, map[string]config.ModelConfig{
			"high": resizeModel(10, 20, 80, 0),
			"low":  resizeModel(1, 10, 40, 0),
		})
		high := planner.PlanFor("high", nil, nil, nil, true)
		applyResizePlan(t, planner, high)
		plan := planner.PlanFor("low", []string{"high"}, nil, nil, true)
		require.True(t, plan.Empty())
		require.Equal(t, int64(80), planner.current["high"]["ram"])
		require.Equal(t, int64(20), planner.current["low"]["ram"])
		require.True(t, planner.PlanFor("low", []string{"high", "low"}, nil, nil, false).Empty())

		released := planner.Rebalance([]string{"low"}, nil)
		require.Empty(t, released.Before)
		require.Equal(t, []scheduler.ResizeOp{{Model: "low", Pool: "ram", From: 20, To: 40}}, released.After)
		applyResizePlan(t, planner, released)
		require.Equal(t, int64(40), planner.current["low"]["ram"])
	})

	t.Run("new higher priority shrinks lower cost before load", func(t *testing.T) {
		planner, _ := newResizePlanner(80, map[string]config.ModelConfig{
			"high": resizeModel(10, 20, 70, 0),
			"low":  resizeModel(1, 10, 30, 0),
		})
		low := planner.PlanFor("low", nil, nil, nil, true)
		applyResizePlan(t, planner, low) // low starts at 30
		plan := planner.PlanFor("high", []string{"low"}, nil, nil, true)
		require.Equal(t, []scheduler.ResizeOp{{Model: "low", Pool: "ram", From: 30, To: 10}}, plan.Before)
		require.Empty(t, plan.After)
		require.Equal(t, int64(70), planner.current["high"]["ram"])
		applyResizePlan(t, planner, plan)
		require.Equal(t, int64(10), planner.current["low"]["ram"])
	})

	t.Run("new lower priority shrinks higher only for its min", func(t *testing.T) {
		planner, _ := newResizePlanner(100, map[string]config.ModelConfig{
			"high": resizeModel(10, 20, 90, 0),
			"low":  resizeModel(1, 20, 60, 0),
		})
		applyResizePlan(t, planner, planner.PlanFor("high", nil, nil, nil, true))
		require.Equal(t, int64(90), planner.current["high"]["ram"])
		plan := planner.PlanFor("low", []string{"high"}, nil, nil, true)
		require.Equal(t, []scheduler.ResizeOp{{Model: "high", Pool: "ram", From: 90, To: 80}}, plan.Before)
		require.Empty(t, plan.After)
		require.Equal(t, int64(20), planner.current["low"]["ram"], "starts at max available")
	})

	t.Run("admission shrinks any resident to fit target min", func(t *testing.T) {
		planner, _ := newResizePlanner(100, map[string]config.ModelConfig{
			"high": resizeModel(10, 20, 80, 0),
			"low":  resizeModel(1, 30, 30, 0),
		})
		high := planner.PlanFor("high", nil, nil, nil, true)
		applyResizePlan(t, planner, high) // high is at 80
		plan := planner.PlanFor("low", []string{"high"}, nil, nil, true)
		require.Equal(t, []scheduler.ResizeOp{{Model: "high", Pool: "ram", From: 80, To: 70}}, plan.Before)
		require.Empty(t, plan.After)
		require.Equal(t, int64(30), planner.current["low"]["ram"])
		applyResizePlan(t, planner, plan)
	})

	t.Run("failed resize keeps old capacity and retries", func(t *testing.T) {
		planner, _ := newResizePlanner(80, map[string]config.ModelConfig{
			"high": resizeModel(10, 20, 70, 0),
			"low":  resizeModel(1, 10, 30, 0),
		})
		applyResizePlan(t, planner, planner.PlanFor("low", nil, nil, nil, true))
		plan := planner.PlanFor("high", []string{"low"}, nil, nil, true)
		require.Len(t, plan.Before, 1)
		planner.ResizeDone(plan.Before[0], fmt.Errorf("boom"))
		require.Equal(t, int64(30), planner.current["low"]["ram"])
		retry := planner.PlanFor("high", []string{"high", "low"}, nil, nil, false)
		require.Equal(t, []scheduler.ResizeOp{{Model: "low", Pool: "ram", From: 30, To: 10}}, retry.Before)
	})
}

// TestCapacity_ContentionTimers checks when lower-cost residents get a
// contention timer, that expiry unloads them once, and that TTL 0 disables it.
func TestCapacity_ContentionTimers(t *testing.T) {
	t.Run("starts once and expires", func(t *testing.T) {
		planner, timers := newResizePlanner(100, map[string]config.ModelConfig{
			"high": resizeModel(10, 20, 90, 0),
			"low":  resizeModel(1, 20, 20, 5),
		})
		var expired []string
		planner.SetOnContentionExpired(func(id string) { expired = append(expired, id) })
		applyResizePlan(t, planner, planner.PlanFor("low", nil, nil, nil, true))
		plan := planner.PlanFor("high", []string{"low"}, nil, nil, true)
		// high starts at 100-20 = 80, below max 90 because low's min blocks it.
		require.True(t, plan.Empty())
		require.Equal(t, int64(80), planner.current["high"]["ram"])
		applyResizePlan(t, planner, plan)
		require.Len(t, timers.timers, 1)

		// Another request while still contended keeps the existing timer.
		require.True(t, planner.PlanFor("high", []string{"high", "low"}, nil, nil, false).Empty())
		require.Len(t, timers.timers, 1)

		timers.now = timers.now.Add(5 * time.Second)
		timers.timers[0].fn()
		require.Equal(t, []string{"low"}, expired)
		timers.timers[0].fn()
		require.Equal(t, []string{"low"}, expired, "expired timer fires once")
	})

	t.Run("disabled by zero TTL", func(t *testing.T) {
		planner, timers := newResizePlanner(100, map[string]config.ModelConfig{
			"high": resizeModel(10, 20, 90, 0),
			"low":  resizeModel(1, 20, 20, 0),
		})
		applyResizePlan(t, planner, planner.PlanFor("low", nil, nil, nil, true))
		applyResizePlan(t, planner, planner.PlanFor("high", []string{"low"}, nil, nil, true))
		require.Empty(t, timers.timers)
	})

	t.Run("equal cost is not contention", func(t *testing.T) {
		planner, timers := newResizePlanner(100, map[string]config.ModelConfig{
			"a": resizeModel(5, 20, 90, 5),
			"b": resizeModel(5, 20, 20, 5),
		})
		applyResizePlan(t, planner, planner.PlanFor("b", nil, nil, nil, true))
		applyResizePlan(t, planner, planner.PlanFor("a", []string{"b"}, nil, nil, true))
		require.Empty(t, timers.timers)
	})

	t.Run("cancels when target reaches max", func(t *testing.T) {
		planner, timers := newResizePlanner(100, map[string]config.ModelConfig{
			"high": resizeModel(10, 20, 90, 0),
			"low":  resizeModel(1, 20, 20, 5),
		})
		applyResizePlan(t, planner, planner.PlanFor("low", nil, nil, nil, true))
		applyResizePlan(t, planner, planner.PlanFor("high", []string{"low"}, nil, nil, true))
		require.Len(t, timers.timers, 1)
		planner.OnUnload([]string{"low"})
		plan := planner.Rebalance([]string{"high"}, nil)
		require.Equal(t, []scheduler.ResizeOp{{Model: "high", Pool: "ram", From: 80, To: 90}}, plan.After)
		applyResizePlan(t, planner, plan)
		require.True(t, timers.timers[0].canceled)
		require.Empty(t, planner.contention)
	})

	t.Run("unload and failed swap clear state", func(t *testing.T) {
		planner, timers := newResizePlanner(100, map[string]config.ModelConfig{
			"high": resizeModel(10, 20, 90, 0),
			"low":  resizeModel(1, 20, 20, 5),
		})
		applyResizePlan(t, planner, planner.PlanFor("low", nil, nil, nil, true))
		applyResizePlan(t, planner, planner.PlanFor("high", []string{"low"}, nil, nil, true))
		require.Len(t, timers.timers, 1)
		planner.OnUnload([]string{"low"})
		require.True(t, timers.timers[0].canceled)
		require.Empty(t, planner.contention)
		require.NotContains(t, planner.current, "low")

		planner.OnSwapDone("high", fmt.Errorf("start failed"))
		require.NotContains(t, planner.current, "high")
	})

	t.Run("zero-min resident is shrunk instead of contended", func(t *testing.T) {
		planner, timers := newResizePlanner(100, map[string]config.ModelConfig{
			"high": resizeModel(10, 20, 100, 0),
			"low":  resizeModel(1, 0, 20, 5),
		})
		applyResizePlan(t, planner, planner.PlanFor("low", nil, nil, nil, true))
		plan := planner.PlanFor("high", []string{"low"}, nil, nil, true)
		require.Equal(t, []scheduler.ResizeOp{{Model: "low", Pool: "ram", From: 20, To: 0}}, plan.Before)
		require.Empty(t, plan.After)
		require.Equal(t, int64(100), planner.current["high"]["ram"])
		applyResizePlan(t, planner, plan)
		require.Empty(t, timers.timers)
	})
}

// TestCapacity_ResizeCommandString checks direction selection and placeholder
// expansion for generated resize commands.
func TestCapacity_ResizeCommandString(t *testing.T) {
	both := config.ResizeConfig{ResizeCmd: "set ${OLD_CAPACITY} ${NEW_CAPACITY}"}
	got, err := resizeCommandString(both, 10, 20)
	require.NoError(t, err)
	require.Equal(t, "set 10 20", got)
	got, err = resizeCommandString(both, 20, 10)
	require.NoError(t, err)
	require.Equal(t, "set 20 10", got)

	paired := config.ResizeConfig{GrowCmd: "grow ${NEW_CAPACITY}", ShrinkCmd: "shrink ${OLD_CAPACITY}"}
	got, err = resizeCommandString(paired, 10, 20)
	require.NoError(t, err)
	require.Equal(t, "grow 20", got)
	got, err = resizeCommandString(paired, 20, 10)
	require.NoError(t, err)
	require.Equal(t, "shrink 20", got)
	_, err = resizeCommandString(paired, 10, 10)
	require.Error(t, err)
}

// TestCapacity_ResizeHelperProcess is a subprocess helper for resize
// execution tests. It appends the old and new capacity arguments to the file
// named by LLAMA_SWAP_RESIZE_LOG.
func TestCapacity_ResizeHelperProcess(t *testing.T) {
	if os.Getenv("LLAMA_SWAP_RESIZE_HELPER") != "1" {
		return
	}
	idx := slices.Index(os.Args, "--")
	if idx < 0 || len(os.Args) < idx+3 {
		t.Fatalf("helper args: %v", os.Args)
	}
	file, err := os.OpenFile(os.Getenv("LLAMA_SWAP_RESIZE_LOG"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := fmt.Fprintf(file, "%s %s\n", os.Args[idx+1], os.Args[idx+2]); err != nil {
		t.Fatal(err)
	}
}

func resizeHelperModel(cost, min, max int64, contentionTTL int, logPath string) config.ModelConfig {
	command := fmt.Sprintf("%q -test.run=TestCapacity_ResizeHelperProcess -- ${OLD_CAPACITY} ${NEW_CAPACITY}", os.Args[0])
	return config.ModelConfig{
		EvictCost:     cost,
		ContentionTTL: contentionTTL,
		Capacities:    map[string]config.CapacitySpec{"ram": {Min: min, Max: max}},
		Resize:        map[string]config.ResizeConfig{"ram": {ResizeCmd: command}},
		Env:           []string{"LLAMA_SWAP_RESIZE_HELPER=1", "LLAMA_SWAP_RESIZE_LOG=" + logPath},
	}
}

func readResizeLog(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return ""
	}
	require.NoError(t, err)
	return string(data)
}

// TestCapacity_ResizeExecution checks that a model starts at its allocation
// without a load-time resize, shrinks existing models before a new load, and
// grows immediately when another model unloads.
func TestCapacity_ResizeExecution(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "resize.log")
	aConf := resizeHelperModel(10, 20, 90, 0, logPath)
	bConf := config.ModelConfig{
		EvictCost:  20,
		Capacities: map[string]config.CapacitySpec{"ram": {Min: 50, Max: 50}},
	}
	conf := config.Config{
		HealthCheckTimeout: 5,
		Models:             map[string]config.ModelConfig{"a": aConf, "b": bConf},
	}
	capacity := &config.CapacityConfig{Pools: map[string]int64{"ram": 100}}
	planner := &capacitySwapper{capacity: capacity, models: conf.Models, logger: logmon.NewWriter(io.Discard)}
	a, b := newFakeProcess("a"), newFakeProcess("b")
	a.autoReady, b.autoReady = true, true
	r := newTestBaseWithConfig(t, conf, map[string]process.Process{"a": a, "b": b}, planner)

	request := func(id string) {
		t.Helper()
		w := httptest.NewRecorder()
		r.ServeHTTP(w, newRequest(id))
		require.Equal(t, 200, w.Code)
	}
	request("a")
	require.Empty(t, readResizeLog(t, logPath), "a starts at max without a resize")

	request("b")
	require.Equal(t, "90 50\n", readResizeLog(t, logPath))

	r.Unload(time.Second, "b")
	require.Eventually(t, func() bool {
		return readResizeLog(t, logPath) == "90 50\n50 90\n"
	}, 3*time.Second, 10*time.Millisecond)
}

// TestCapacity_ContentionTTLUnloadsModel checks that a contending lower-cost
// resident unloads after its contentionTTL and freed capacity grows the
// higher-cost model without waiting for another request.
func TestCapacity_ContentionTTLUnloadsModel(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "resize.log")
	highConf := resizeHelperModel(10, 20, 90, 0, logPath)
	lowConf := config.ModelConfig{
		EvictCost:     1,
		ContentionTTL: 1,
		Capacities:    map[string]config.CapacitySpec{"ram": {Min: 20, Max: 20}},
	}
	conf := config.Config{
		HealthCheckTimeout: 5,
		Models:             map[string]config.ModelConfig{"high": highConf, "low": lowConf},
	}
	capacity := &config.CapacityConfig{Pools: map[string]int64{"ram": 100}}
	planner := &capacitySwapper{capacity: capacity, models: conf.Models, logger: logmon.NewWriter(io.Discard)}
	high, low := newFakeProcess("high"), newFakeProcess("low")
	high.autoReady, low.autoReady = true, true
	r := newTestBaseWithConfig(t, conf, map[string]process.Process{"high": high, "low": low}, planner)
	planner.SetOnContentionExpired(func(id string) { r.Unload(0, id) })

	request := func(id string) {
		t.Helper()
		w := httptest.NewRecorder()
		r.ServeHTTP(w, newRequest(id))
		require.Equal(t, 200, w.Code)
	}
	request("low")
	request("high")
	require.Equal(t, process.StateReady, high.State())
	require.Empty(t, readResizeLog(t, logPath))

	require.Eventually(t, func() bool {
		return low.State() == process.StateStopped
	}, 3*time.Second, 20*time.Millisecond)

	require.Eventually(t, func() bool {
		return strings.Contains(readResizeLog(t, logPath), "80 90\n")
	}, 3*time.Second, 10*time.Millisecond)
}

// TestCapacity_SelfStoppedProcessRebalances checks that a process leaving the
// resident set on its own (for example TTL unloading) triggers growth of the
// remaining models.
func TestCapacity_SelfStoppedProcessRebalances(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "resize.log")
	aConf := resizeHelperModel(10, 20, 90, 0, logPath)
	bConf := config.ModelConfig{
		EvictCost:     1,
		ContentionTTL: 0,
		Capacities:    map[string]config.CapacitySpec{"ram": {Min: 20, Max: 20}},
	}
	conf := config.Config{
		HealthCheckTimeout: 5,
		Models:             map[string]config.ModelConfig{"a": aConf, "b": bConf},
	}
	capacity := &config.CapacityConfig{Pools: map[string]int64{"ram": 100}}
	planner := &capacitySwapper{capacity: capacity, models: conf.Models, logger: logmon.NewWriter(io.Discard)}
	a, b := newFakeProcess("a"), newFakeProcess("b")
	a.autoReady, b.autoReady = true, true
	r := newTestBaseWithConfig(t, conf, map[string]process.Process{"a": a, "b": b}, planner)

	request := func(id string) {
		t.Helper()
		w := httptest.NewRecorder()
		r.ServeHTTP(w, newRequest(id))
		require.Equal(t, 200, w.Code)
	}
	request("a")
	request("b")
	require.Equal(t, "90 80\n", readResizeLog(t, logPath))

	// Simulate a TTL self-unload: the process stops and emits its state change.
	b.setState(process.StateStopped)
	event.Emit(swaputil.ProcessStateChangeEvent{
		ProcessName: "b",
		OldState:    string(process.StateReady),
		NewState:    string(process.StateStopped),
	})
	require.Eventually(t, func() bool {
		return readResizeLog(t, logPath) == "90 80\n80 90\n"
	}, 3*time.Second, 10*time.Millisecond)
}
