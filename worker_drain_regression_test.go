package ferricstore

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type workflowDrainRaceServer struct {
	mu                sync.Mutex
	batches           [][]string
	stepContinueFn    func(ctx context.Context, args []any) (any, error)
	extendLeaseFn     func(ctx context.Context, args []any) (any, error)
	setValueFn        func(ctx context.Context, args []any) (any, error)
	releaseFn         func(ctx context.Context, args []any) (any, error)
	releasedIDs       []string
	releasedLeases    []string
	releasedFences    []int64
	releasedReasons   []string
	releaseHasDeadl   []bool
	releaseCtxErrs    []error
	releaseMaxRemains []time.Duration
}

func (s *workflowDrainRaceServer) Do(ctx context.Context, args ...any) (any, error) {
	name := asString(args[0])
	switch name {
	case "FLOW.CLAIM_DUE":
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if len(s.batches) == 0 {
			return []any{}, nil
		}
		records := make([]any, 0, len(s.batches[0]))
		for _, id := range s.batches[0] {
			records = append(records, claimedRecord(id, "lease", 1))
		}
		s.batches = s.batches[1:]
		return records, nil
	case "FLOW.EXTEND_LEASE":
		if s.extendLeaseFn != nil {
			return s.extendLeaseFn(ctx, args)
		}
		return claimedRecord(asString(args[1]), asString(args[2]), asInt64(optionValue(args, "FENCING"))), nil
	case "SET":
		if s.setValueFn != nil {
			return s.setValueFn(ctx, args)
		}
		return "OK", nil
	case "FLOW.STEP_CONTINUE":
		if s.stepContinueFn != nil {
			return s.stepContinueFn(ctx, args)
		}
		return claimedRecord(asString(args[1]), "renewed", 2), nil
	case "FLOW.RELEASE":
		s.recordReleaseCtx(ctx)
		if s.releaseFn != nil {
			return s.releaseFn(ctx, args)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.releasedIDs = append(s.releasedIDs, asString(args[1]))
		s.releasedLeases = append(s.releasedLeases, asString(args[2]))
		s.releasedFences = append(s.releasedFences, asInt64(optionValue(args, "FENCING")))
		s.releasedReasons = append(s.releasedReasons, optionValue(args, "REASON"))
		s.mu.Unlock()
		return "OK", nil
	case "FLOW.RELEASE_MANY":
		s.recordReleaseCtx(ctx)
		if s.releaseFn != nil {
			return s.releaseFn(ctx, args)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		items := args[slices.IndexFunc(args, func(arg any) bool { return asString(arg) == "ITEMS" })+1:]
		replies := make([]any, 0, len(items)/4)
		reason := optionValue(args, "REASON")
		s.mu.Lock()
		for ; len(items) > 0; items = items[4:] {
			s.releasedIDs = append(s.releasedIDs, asString(items[0]))
			s.releasedLeases = append(s.releasedLeases, asString(items[2]))
			s.releasedFences = append(s.releasedFences, asInt64(items[3]))
			s.releasedReasons = append(s.releasedReasons, reason)
			replies = append(replies, "OK")
		}
		s.mu.Unlock()
		return replies, nil
	case "FLOW.COMPLETE":
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return "OK", nil
	}
	return nil, errors.New("unexpected command " + name)
}

func (s *workflowDrainRaceServer) recordReleaseCtx(ctx context.Context) {
	deadline, hasDeadline := ctx.Deadline()
	var remaining time.Duration
	if hasDeadline {
		remaining = time.Until(deadline)
	}
	s.mu.Lock()
	s.releaseHasDeadl = append(s.releaseHasDeadl, hasDeadline)
	s.releaseCtxErrs = append(s.releaseCtxErrs, ctx.Err())
	s.releaseMaxRemains = append(s.releaseMaxRemains, remaining)
	s.mu.Unlock()
}

func (s *workflowDrainRaceServer) releasedSnapshot() (ids, leases []string, fences []int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.releasedIDs), slices.Clone(s.releasedLeases), slices.Clone(s.releasedFences)
}

func TestWorkflowDrainExpirySurfacesDurableMutationUncertainWithoutStaleRelease(t *testing.T) {
	for _, op := range []string{"Advance", "Step"} {
		t.Run(op, func(t *testing.T) {
			server := &workflowDrainRaceServer{
				batches: [][]string{{"a", "b"}},
				stepContinueFn: func(_ context.Context, _ []any) (any, error) {
					// Simulate an ambiguous post-send transport failure: not wrapped in commandNotSentError,
					// so Advance/Step marks the workflow state as ErrDurableMutationUncertain.
					return nil, errors.New("connection reset while reading STEP_CONTINUE reply")
				},
			}
			uncertainRecorded := make(chan struct{})
			bRunning := make(chan struct{})
			handlerDone := make(chan struct{})

			wf := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("t", "queued").
				State("queued", func(ctx context.Context, w WorkflowContext) (Outcome, error) {
					if w.ID() == "a" {
						defer close(handlerDone)
						var err error
						if op == "Advance" {
							_, err = w.Advance(ctx, "ready")
						} else {
							_, err = w.Step(ctx, "charge", func() (any, error) { return "ok", nil }, "ready")
						}
						if !errors.Is(err, ErrDurableMutationUncertain) {
							t.Errorf("%s err = %v, want ErrDurableMutationUncertain", op, err)
						}
						close(uncertainRecorded)
						// Stay running past drain timeout so drain expiry takes ownership.
						<-ctx.Done()
						return nil, ctx.Err()
					}
					close(bRunning)
					<-ctx.Done()
					return nil, ctx.Err()
				}).
				State("ready", func(context.Context, WorkflowContext) (Outcome, error) {
					return CompleteWith(nil), nil
				})

			handle := wf.Worker("w", []string{"queued"}, WorkerOptions{Concurrency: 2}).
				Start(context.Background(), time.Millisecond)

			<-uncertainRecorded
			<-bRunning
			result, err := handle.Drain(DrainOptions{Timeout: 10 * time.Millisecond, Reason: "deploy"})
			<-handlerDone

			if !errors.Is(err, ErrDurableMutationUncertain) {
				t.Fatalf("Drain err = %v, want ErrDurableMutationUncertain", err)
			}
			ids, _, _ := server.releasedSnapshot()
			if slices.Contains(ids, "a") {
				t.Fatalf("uncertain job a was released with stale claim: released=%v", ids)
			}
			if !slices.Equal(ids, []string{"b"}) || result.Released != 1 {
				t.Fatalf("released=%v result=%+v, want only non-uncertain job b released", ids, result)
			}
		})
	}
}

func TestWorkflowDrainReleasesRotatedLeaseAdoptedAfterTake(t *testing.T) {
	for _, op := range []string{"Advance", "Step"} {
		t.Run(op, func(t *testing.T) {
			stepInFlight := make(chan struct{})
			staleReleaseSeen := make(chan struct{})
			rotatedReleased := make(chan struct{})
			var staleOnce sync.Once
			var rotatedOnce sync.Once

			var server *workflowDrainRaceServer
			server = &workflowDrainRaceServer{
				batches: [][]string{{"a"}},
				stepContinueFn: func(_ context.Context, args []any) (any, error) {
					close(stepInFlight)
					// Hold STEP_CONTINUE reply until drain's take() has already read
					// the pre-step lease ("lease", fence 1) and attempted FLOW.RELEASE.
					<-staleReleaseSeen
					rec := claimedRecord(asString(args[1]), "renewed", 2)
					rec["run_state"] = "ready"
					return rec, nil
				},
				releaseFn: func(_ context.Context, args []any) (any, error) {
					id := asString(args[1])
					lease := asString(args[2])
					fence := asInt64(optionValue(args, "FENCING"))
					reason := optionValue(args, "REASON")
					if lease == "lease" && fence == 1 {
						staleOnce.Do(func() { close(staleReleaseSeen) })
						return nil, &NativeError{Kind: "error", Value: "ERR stale flow lease"}
					}
					server.mu.Lock()
					server.releasedIDs = append(server.releasedIDs, id)
					server.releasedLeases = append(server.releasedLeases, lease)
					server.releasedFences = append(server.releasedFences, fence)
					server.releasedReasons = append(server.releasedReasons, reason)
					server.mu.Unlock()
					if lease == "renewed" && fence == 2 {
						rotatedOnce.Do(func() { close(rotatedReleased) })
					}
					return "OK", nil
				},
			}

			wf := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("t", "queued").
				State("queued", func(ctx context.Context, w WorkflowContext) (Outcome, error) {
					// Use a non-canceled context for the in-flight RPC to model the
					// server committing and replying right as drain expires.
					if op == "Advance" {
						outcome, err := w.Advance(context.Background(), "ready")
						return outcome, err
					}
					step, err := w.Step(context.Background(), "charge", func() (any, error) { return "ok", nil }, "ready")
					if err != nil {
						return nil, err
					}
					return step.OutcomeOr(CompleteWith(nil)), nil
				}).
				State("ready", func(context.Context, WorkflowContext) (Outcome, error) {
					return CompleteWith(nil), nil
				})

			handle := wf.Worker("w", []string{"queued"}, WorkerOptions{}).
				Start(context.Background(), time.Millisecond)

			<-stepInFlight
			if _, err := handle.Drain(DrainOptions{Timeout: 5 * time.Millisecond, Reason: "deploy"}); err != nil {
				t.Fatalf("Drain err = %v", err)
			}

			select {
			case <-rotatedReleased:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for best-effort release of rotated lease adopted after take()")
			}

			ids, leases, fences := server.releasedSnapshot()
			if !slices.Equal(ids, []string{"a"}) || !slices.Equal(leases, []string{"renewed"}) || !slices.Equal(fences, []int64{2}) {
				t.Fatalf("rotated release = (ids=%v leases=%v fences=%v), want (a, renewed, 2)", ids, leases, fences)
			}
			server.mu.Lock()
			reasons := slices.Clone(server.releasedReasons)
			server.mu.Unlock()
			if !slices.Equal(reasons, []string{"deploy"}) {
				t.Fatalf("rotated release reasons = %v, want [deploy]", reasons)
			}
		})
	}
}

func TestNormalReleaseWithHonorsCallerContextCancellationAndDeadline(t *testing.T) {
	t.Run("queue canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		server := &workflowDrainRaceServer{batches: [][]string{{"a"}}}
		worker := NewQueueClient(NewClientWithExecutor(server)).Queue("t").Worker("w", func(_ context.Context, _ FlowRecord) error {
			cancel()
			return ReleaseWith("defer")
		}, WorkerOptions{})

		result, err := worker.RunOnce(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("QueueWorker ReleaseWith with canceled ctx = (%+v, %v), want context.Canceled", result, err)
		}
		ids, _, _ := server.releasedSnapshot()
		if len(ids) != 0 {
			t.Fatalf("canceled ReleaseWith unexpectedly released %v", ids)
		}
	})

	t.Run("workflow canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		server := &workflowDrainRaceServer{batches: [][]string{{"a"}}}
		wf := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("t", "queued").
			State("queued", func(_ context.Context, _ WorkflowContext) (Outcome, error) {
				cancel()
				return ReleaseWith("defer"), nil
			})

		result, err := wf.Worker("w", []string{"queued"}, WorkerOptions{}).RunOnce(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("WorkflowWorker ReleaseWith with canceled ctx = (%+v, %v), want context.Canceled", result, err)
		}
		ids, _, _ := server.releasedSnapshot()
		if len(ids) != 0 {
			t.Fatalf("canceled ReleaseWith unexpectedly released %v", ids)
		}
	})

	t.Run("queue deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		server := &workflowDrainRaceServer{
			batches: [][]string{{"a"}},
			releaseFn: func(rctx context.Context, _ []any) (any, error) {
				select {
				case <-rctx.Done():
					return nil, rctx.Err()
				case <-time.After(200 * time.Millisecond):
					return nil, errors.New("release context ignored caller deadline")
				}
			},
		}
		worker := NewQueueClient(NewClientWithExecutor(server)).Queue("t").Worker("w", func(_ context.Context, _ FlowRecord) error {
			return ReleaseWith("defer")
		}, WorkerOptions{})

		_, err := worker.RunOnce(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("QueueWorker ReleaseWith with expired deadline = %v, want context.DeadlineExceeded", err)
		}
	})
}

func TestDrainReleaseUsesBoundedDetachedContextAndSurfacesServerErrorsWhenWorkerCtxCanceled(t *testing.T) {
	for _, kind := range []string{"queue", "workflow"} {
		t.Run(kind+" bounded detached and surfaces error", func(t *testing.T) {
			workerCtx, cancelWorker := context.WithCancel(context.Background())
			defer cancelWorker()

			running := make(chan struct{})
			gate := make(chan struct{})
			var gateOnce sync.Once

			releaseErr := &NativeError{Kind: "error", Value: "ERR unknown command 'FLOW.RELEASE'"}
			server := &workflowDrainRaceServer{
				batches: [][]string{{"a", "b"}},
				releaseFn: func(ctx context.Context, _ []any) (any, error) {
					gateOnce.Do(func() { close(gate) })
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					return nil, releaseErr
				},
			}

			var drain func(DrainOptions) (int, error)
			if kind == "queue" {
				handle := NewQueueClient(NewClientWithExecutor(server)).Queue("t").Worker("w", func(_ context.Context, job FlowRecord) error {
					if job.ID == "a" {
						close(running)
						<-gate
					}
					return nil
				}, WorkerOptions{Concurrency: 1}).Start(workerCtx, time.Millisecond)
				drain = func(opt DrainOptions) (int, error) {
					res, err := handle.Drain(opt)
					return res.Released, err
				}
			} else {
				wf := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("t", "queued").
					State("queued", func(_ context.Context, w WorkflowContext) (Outcome, error) {
						if w.ID() == "a" {
							close(running)
							<-gate
						}
						return CompleteWith(nil), nil
					})
				handle := wf.Worker("w", []string{"queued"}, WorkerOptions{Concurrency: 1}).Start(workerCtx, time.Millisecond)
				drain = func(opt DrainOptions) (int, error) {
					res, err := handle.Drain(opt)
					return res.Released, err
				}
			}

			<-running
			// Cancel the worker context while job "a" is still running, before
			// Drain begins, so the drain hand-back for job "b" executes with a
			// canceled workerCtx (testing bounded detachment + error surfacing).
			cancelWorker()

			_, err := drain(DrainOptions{Timeout: 50 * time.Millisecond})
			if err == nil || !strings.Contains(err.Error(), "FLOW.RELEASE") {
				t.Fatalf("%s Drain err = %v, want server release error surfaced even with canceled worker ctx", kind, err)
			}

			server.mu.Lock()
			hasDeadl := slices.Clone(server.releaseHasDeadl)
			ctxErrs := slices.Clone(server.releaseCtxErrs)
			remains := slices.Clone(server.releaseMaxRemains)
			server.mu.Unlock()
			if len(hasDeadl) == 0 {
				t.Fatalf("%s drain never issued release", kind)
			}
			for i := range hasDeadl {
				if !hasDeadl[i] {
					t.Fatalf("%s drain release %d had unbounded context (no deadline)", kind, i)
				}
				if remains[i] <= 0 || remains[i] > defaultDrainReleaseTimeout+time.Second {
					t.Fatalf("%s drain release %d remaining timeout = %v, want (0, %v]", kind, i, remains[i], defaultDrainReleaseTimeout)
				}
				if ctxErrs[i] != nil {
					t.Fatalf("%s drain release %d context was canceled: %v", kind, i, ctxErrs[i])
				}
			}
		})
	}
}

func TestDrainReleaseTimeoutSurfacesWhenWorkerCtxCanceled(t *testing.T) {
	for _, kind := range []string{"queue", "workflow"} {
		t.Run(kind, func(t *testing.T) {
			previousTimeout := drainReleaseTimeout
			drainReleaseTimeout = 20 * time.Millisecond
			t.Cleanup(func() { drainReleaseTimeout = previousTimeout })

			workerCtx, cancelWorker := context.WithCancel(context.Background())
			defer cancelWorker()

			running := make(chan struct{})
			gate := make(chan struct{})
			handlerDone := make(chan struct{})
			var gateOnce sync.Once

			server := &workflowDrainRaceServer{
				batches: [][]string{{"a", "b"}},
				releaseFn: func(ctx context.Context, _ []any) (any, error) {
					if err := ctx.Err(); err != nil {
						return nil, errors.New("drain release context was already canceled before timeout: " + err.Error())
					}
					gateOnce.Do(func() { close(gate) })
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-time.After(time.Second):
						return nil, errors.New("drain release context did not enforce timeout")
					}
				},
			}

			var drain func(DrainOptions) error
			if kind == "queue" {
				handle := NewQueueClient(NewClientWithExecutor(server)).Queue("t").Worker("w", func(_ context.Context, job FlowRecord) error {
					if job.ID == "a" {
						defer close(handlerDone)
						close(running)
						<-gate
					}
					return nil
				}, WorkerOptions{Concurrency: 1}).Start(workerCtx, time.Millisecond)
				drain = func(opt DrainOptions) error {
					_, err := handle.Drain(opt)
					return err
				}
			} else {
				wf := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("t", "queued").
					State("queued", func(_ context.Context, w WorkflowContext) (Outcome, error) {
						if w.ID() == "a" {
							defer close(handlerDone)
							close(running)
							<-gate
						}
						return CompleteWith(nil), nil
					})
				handle := wf.Worker("w", []string{"queued"}, WorkerOptions{Concurrency: 1}).Start(workerCtx, time.Millisecond)
				drain = func(opt DrainOptions) error {
					_, err := handle.Drain(opt)
					return err
				}
			}

			<-running
			cancelWorker()

			err := drain(DrainOptions{Timeout: 50 * time.Millisecond})
			<-handlerDone
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("%s Drain err = %v, want detached drain-release context.DeadlineExceeded surfaced", kind, err)
			}
		})
	}
}

func TestWorkflowDrainSurfacesUncertainCausedByContextCanceledWhenWorkerCtxCanceled(t *testing.T) {
	t.Run("cancel before Drain", func(t *testing.T) {
		workerCtx, cancelWorker := context.WithCancel(context.Background())
		defer cancelWorker()

		uncertainRecorded := make(chan struct{})
		server := &workflowDrainRaceServer{
			batches: [][]string{{"a"}},
			stepContinueFn: func(_ context.Context, _ []any) (any, error) {
				// Ambiguous cancellation after send: ErrDurableMutationUncertain wraps context.Canceled.
				return nil, context.Canceled
			},
		}

		wf := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("t", "queued").
			State("queued", func(ctx context.Context, w WorkflowContext) (Outcome, error) {
				_, _ = w.Advance(ctx, "ready")
				close(uncertainRecorded)
				<-ctx.Done()
				return nil, ctx.Err()
			}).
			State("ready", func(context.Context, WorkflowContext) (Outcome, error) {
				return CompleteWith(nil), nil
			})

		handle := wf.Worker("w", []string{"queued"}, WorkerOptions{}).Start(workerCtx, time.Millisecond)
		<-uncertainRecorded
		// Cancel workerCtx and wait for the worker loop to exit BEFORE Drain begins,
		// deterministically covering the cancel-before-Drain race.
		cancelWorker()
		<-handle.done

		_, err := handle.Drain(DrainOptions{Timeout: 10 * time.Millisecond})
		if !errors.Is(err, ErrDurableMutationUncertain) {
			t.Fatalf("Drain err = %v, want ErrDurableMutationUncertain after cancel-before-Drain", err)
		}
	})

	t.Run("Stop", func(t *testing.T) {
		uncertainRecorded := make(chan struct{})
		server := &workflowDrainRaceServer{
			batches: [][]string{{"a"}},
			stepContinueFn: func(_ context.Context, _ []any) (any, error) {
				return nil, context.Canceled
			},
		}

		wf := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("t", "queued").
			State("queued", func(ctx context.Context, w WorkflowContext) (Outcome, error) {
				_, _ = w.Advance(ctx, "ready")
				close(uncertainRecorded)
				<-ctx.Done()
				return nil, ctx.Err()
			}).
			State("ready", func(context.Context, WorkflowContext) (Outcome, error) {
				return CompleteWith(nil), nil
			})

		handle := wf.Worker("w", []string{"queued"}, WorkerOptions{}).Start(context.Background(), time.Millisecond)
		<-uncertainRecorded
		handle.Stop()

		_, err := handle.Join()
		if !errors.Is(err, ErrDurableMutationUncertain) {
			t.Fatalf("Join after Stop err = %v, want ErrDurableMutationUncertain", err)
		}
	})

	t.Run("drain expiry while worker ctx canceled", func(t *testing.T) {
		workerCtx, cancelWorker := context.WithCancel(context.Background())
		defer cancelWorker()

		uncertainRecorded := make(chan struct{})
		gate := make(chan struct{})
		handlerDone := make(chan struct{})
		server := &workflowDrainRaceServer{
			batches: [][]string{{"a"}},
			stepContinueFn: func(_ context.Context, _ []any) (any, error) {
				return nil, context.Canceled
			},
		}

		wf := NewWorkflowClient(NewClientWithExecutor(server)).Workflow("t", "queued").
			State("queued", func(ctx context.Context, w WorkflowContext) (Outcome, error) {
				defer close(handlerDone)
				_, _ = w.Advance(ctx, "ready")
				close(uncertainRecorded)
				// Block past drain expiry so heldBatch.take() settles the uncertain job.
				<-gate
				return nil, ctx.Err()
			}).
			State("ready", func(context.Context, WorkflowContext) (Outcome, error) {
				return CompleteWith(nil), nil
			})

		handle := wf.Worker("w", []string{"queued"}, WorkerOptions{}).Start(workerCtx, time.Millisecond)
		<-uncertainRecorded
		cancelWorker()

		_, err := handle.Drain(DrainOptions{Timeout: 10 * time.Millisecond})
		close(gate)
		<-handlerDone
		if !errors.Is(err, ErrDurableMutationUncertain) {
			t.Fatalf("Drain expiry err = %v, want ErrDurableMutationUncertain", err)
		}
		if ids, _, _ := server.releasedSnapshot(); len(ids) != 0 {
			t.Fatalf("uncertain job was released during drain expiry: %v", ids)
		}
	})
}
