package storage

import (
	"context"
	"sort"
	"time"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/internal/parallel"
	"github.com/oteldb/storage/recordengine"
	"github.com/oteldb/storage/signal"
)

type maintTask struct {
	run      func()
	pressure int64
	deferred bool
}

func sortMaintTasks(tasks []maintTask) {
	sort.SliceStable(tasks, func(i, j int) bool {
		if tasks[i].deferred != tasks[j].deferred {
			return tasks[i].deferred
		}

		return tasks[i].pressure > tasks[j].pressure
	})
}

func runMaintTasks(tasks []maintTask, limit int) {
	sortMaintTasks(tasks)
	for len(tasks) > 0 && tasks[0].deferred {
		tasks[0].run()
		tasks = tasks[1:]
	}

	parallel.ForEach(len(tasks), limit, func(i int) { tasks[i].run() })
}

// tryMaintenanceMerge leaves a busy engine's merge for catch-up after the periodic pass.
func tryMaintenanceMerge(slots chan struct{}, merge func() error) {
	if slots != nil {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			return
		}
	}
	_ = merge()
}

func (s *Storage) appendRecordMaintTasks(
	ctx context.Context, tasks []maintTask, engines map[signal.TenantID]*recordengine.Engine,
	sig signal.Signal, signalPrefix string, owned map[signal.TenantID]struct{},
	sizeCutoffs map[signal.TenantID]sizeRetentionDecision, mergeSlots chan struct{},
) []maintTask {
	coldRecord := func(eng *recordengine.Engine) []ecPartRef {
		ps := eng.Parts()
		refs := make([]ecPartRef, len(ps))
		for i, p := range ps {
			refs[i] = ecPartRef{prefix: p.ID, maxTime: p.MaxTime}
		}

		return refs
	}
	// mergeRecords / refreshRecords mirror the metric pair: the prune follows whatever changed the
	// part set, since that is the only thing that kills a stream identity. A replica reaches it
	// only through the refresh — it never merges.
	mergeRecords := func(tid signal.TenantID, eng *recordengine.Engine, sig signal.Signal) error {
		decision := s.retentionFor(tid, sig, sizeCutoffs[tid].at(sig))
		opts := recordengine.MergeOptions{
			RetainFrom: decision.cutoff, RetentionBoundBy: decision.bound,
			Background: true, // Skip if the merge budget is busy.
		}

		if err := eng.MergeWith(ctx, opts); err != nil {
			return err
		}

		_, err := eng.PruneIdentities(ctx)

		return err
	}

	refreshRecords := func(eng *recordengine.Engine) error {
		if err := eng.RefreshReplica(ctx); err != nil {
			return err
		}

		_, err := eng.PruneIdentities(ctx)

		return err
	}

	for tid, eng := range engines {
		tasks = append(tasks, maintTask{pressure: eng.HeadBytes(), deferred: eng.MergeDeferred(), run: func() {
			s.maintainOneEngine(ctx, tid, signalPrefix, owned, engineOps{
				flush:      func() error { return eng.Flush(ctx) },
				merge:      func() error { return mergeRecords(tid, eng, sig) },
				mergeSlots: mergeSlots,
				refresh:    func() error { return refreshRecords(eng) },
				reload:     func() error { return eng.ReloadFenced(ctx) },
				adopt:      eng.AdoptWants,
				ecParts:    func() []ecPartRef { return coldRecord(eng) },
			})
		}})
	}
	return tasks
}

func (s *Storage) startWorkers(ctx context.Context) error {
	if err := s.registerHealthMetrics(); err != nil {
		_ = s.Close(ctx)
		return errors.Wrap(err, "register storage health metrics")
	}

	walSyncEvery := s.opts.walSyncInterval()
	if s.opts.FlushInterval > 0 || walSyncEvery > 0 {
		s.stopCh = make(chan struct{})
	}

	if s.opts.FlushInterval > 0 {
		maintenanceCtx, cancelMaintenance := context.WithCancel(context.Background())
		s.maintenanceCancel = cancelMaintenance
		s.mergeWake = make(chan struct{}, 1)
		s.wg.Add(1)

		if s.opts.flushThresholdBytes() > 0 {
			s.flushWake = make(chan struct{}, 1)
			s.wg.Add(1)
			go s.runPressureFlush(maintenanceCtx) //nolint:contextcheck // Lifetime is owned by Storage.Close.
		}

		// The maintenance loop's context is created inside the goroutine and scoped to
		// its own lifetime (stopped via stopCh), not to this Open call.
		interval := time.Duration(s.opts.FlushInterval)
		go s.runMaintenance(maintenanceCtx, interval) //nolint:contextcheck // G118: loop-scoped context, see runMaintenance
	}

	if walSyncEvery > 0 {
		s.wg.Add(1)
		go s.runWALSync(walSyncEvery) //nolint:gosec,contextcheck // G118: loop-scoped context, see runWALSync
	}

	return nil
}
