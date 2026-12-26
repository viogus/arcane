package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/robfig/cron/v3"
	"go.uber.org/fx"

	mobyEvents "github.com/moby/moby/api/types/events"

	"kit.getarcane.app/concurrency"
	"kit.getarcane.app/docker/streams/bus"

	"getarcane.dev/arcane/v3/internal/common"
	"getarcane.dev/arcane/v3/internal/config"
	dockerInternal "getarcane.dev/arcane/v3/internal/docker"
	environmentInternal "getarcane.dev/arcane/v3/internal/environment"
	imageupdateInternal "getarcane.dev/arcane/v3/internal/imageupdate"
	projectInternal "getarcane.dev/arcane/v3/internal/project"
	"getarcane.dev/arcane/v3/internal/scheduler/jobcontext"
	"getarcane.dev/arcane/v3/internal/scheduler/runs"
	settingsInternal "getarcane.dev/arcane/v3/internal/settings"
	"getarcane.dev/arcane/v3/pkg/envcontext"
	"getarcane.dev/types/v3"
)

type (
	imageUpdateScanner interface {
		RunImageCheck(ctx context.Context, request types.ImageUpdateCheckRequest) (types.SchedulerOutcome, error)
	}

	pollingSettingReader interface {
		GetBoolSetting(ctx context.Context, key string) bool
		GetStringSetting(ctx context.Context, key string) string
	}

	dockerEventBusProvider interface {
		EventBus() *bus.DockerEventBus
	}

	projectImageRefsBackfiller interface {
		BackfillProjectImageRefs(ctx context.Context) (int, error)
	}

	imageUpdateEnvironments interface {
		ListDockerHostEnvironments(ctx context.Context) (map[string]string, error)
	}

	ImageUpdateWatcher struct {
		imageUpdateService imageUpdateScanner
		settingsService    pollingSettingReader
		dockerService      dockerEventBusProvider
		projectService     projectImageRefsBackfiller
		coordinator        *runs.Coordinator
		// environments reports the docker-host daemons this process polls besides its own.
		environments           imageUpdateEnvironments
		trigger                chan struct{}
		scheduleRefresh        chan struct{}
		cancel                 context.CancelFunc
		done                   chan struct{}
		metadataReady          chan struct{}
		stopped                chan struct{}
		scanRunning            sync.Map
		triggerGeneration      atomic.Uint64
		acknowledgedGeneration atomic.Uint64
		triggeredAt            atomic.Int64
		debounce               time.Duration
		backfillRetry          time.Duration
		metadataReadyOnce      sync.Once
		stoppedOnce            sync.Once
		runMu                  sync.Mutex
		eventDegraded          atomic.Bool
		running                atomic.Bool
		localDockerDisabled    bool
		stopping               atomic.Bool
	}

	ImageUpdateWatcherParams struct {
		fx.In

		Config             *config.Config
		ImageUpdateService *imageupdateInternal.ImageUpdateService
		SettingsService    *settingsInternal.SettingsService
		DockerService      *dockerInternal.DockerClientService
		ProjectService     *projectInternal.ProjectService
		Coordinator        *runs.Coordinator
		Environments       *environmentInternal.EnvironmentService
	}
)

const (
	imageUpdateWatcherDebounce        = 2 * time.Second
	imageUpdateWatcherBackfillRetry   = 5 * time.Second
	imageUpdateWatcherDefaultSchedule = "0 * * * *"
)

func NewImageUpdateWatcher(p ImageUpdateWatcherParams) *ImageUpdateWatcher {
	return &ImageUpdateWatcher{
		imageUpdateService:  p.ImageUpdateService,
		settingsService:     p.SettingsService,
		dockerService:       p.DockerService,
		projectService:      p.ProjectService,
		coordinator:         p.Coordinator,
		environments:        p.Environments,
		localDockerDisabled: p.Config != nil && !p.Config.LocalDockerEnabled,
		debounce:            imageUpdateWatcherDebounce,
		backfillRetry:       imageUpdateWatcherBackfillRetry,
		metadataReady:       make(chan struct{}),
		stopped:             make(chan struct{}),
		trigger:             make(chan struct{}, 1),
		scheduleRefresh:     make(chan struct{}, 1),
	}
}

func (w *ImageUpdateWatcher) Name() string { return "image-polling" }

func (w *ImageUpdateWatcher) Start(ctx context.Context) error {
	if w.stopping.Load() {
		return errors.New("image update watcher cannot be restarted after stop")
	}
	if !w.running.CompareAndSwap(false, true) {
		return errors.New("image update watcher already started")
	}
	defer w.running.Store(false)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	w.runMu.Lock()
	if w.stopping.Load() {
		w.runMu.Unlock()
		cancel()
		return errors.New("image update watcher stopped")
	}
	w.cancel = cancel
	w.done = done
	w.runMu.Unlock()
	defer cancel()
	defer close(done)
	return w.runEventLoop(runCtx)
}

func (w *ImageUpdateWatcher) runEventLoop(runCtx context.Context) error {
	eventCh, unsubscribe := w.dockerService.EventBus().Subscribe(mobyEvents.ImageEventType, bus.SubscribeOptions{Buffer: new(16)})
	defer unsubscribe()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	var workers sync.WaitGroup
	defer workers.Wait()
	metadata := make(chan struct{}, 1)
	submitted := make(chan error, 1)
	submitting := false
	workers.Go(func() { w.runMetadataBackfill(runCtx, metadata) })
	w.RefreshSchedule()
	ready := false
	for {
		select {
		case <-runCtx.Done():
			return nil
		case <-metadata:
			ready = true
			w.metadataReadyOnce.Do(func() { close(w.metadataReady) })
			w.Trigger()
		case <-w.trigger:
			if ready && !submitting && w.settingsService.GetBoolSetting(runCtx, "pollingEnabled") {
				timer.Reset(w.debounce)
			}
		case <-timer.C:
			if !w.scanAdmissionReady(timer, ready, submitting) {
				continue
			}
			submitting = true
			generation := w.triggerGeneration.Load()
			workers.Go(func() { w.submitTriggeredScan(runCtx, generation, submitted) })
		case err := <-submitted:
			submitting = false
			if err != nil && runCtx.Err() == nil {
				slog.ErrorContext(runCtx, "image scan admission failed", "error", err)
			}
			if w.triggerGeneration.Load() != w.acknowledgedGeneration.Load() {
				timer.Reset(w.debounce)
			}
		case <-w.scheduleRefresh:
			if err := w.refreshSchedule(runCtx); err != nil {
				slog.ErrorContext(runCtx, "Failed to checkpoint image polling schedule", "error", err)
			}
		case _, ok := <-eventCh:
			if !ok {
				eventCh = nil
				w.eventDegraded.Store(true)
				continue
			}
			if w.settingsService.GetBoolSetting(runCtx, "imageEventWatcherEnabled") {
				w.Trigger()
			}
		}
	}
}

func (w *ImageUpdateWatcher) runMetadataBackfill(ctx context.Context, metadata chan<- struct{}) {
	for attempt := 1; ctx.Err() == nil; attempt++ {
		var err error
		func() {
			defer concurrency.RecoverToError(&err, "image metadata backfill")
			err = w.backfillProjectImageRefs(ctx, attempt)
		}()
		if err == nil {
			select {
			case metadata <- struct{}{}:
			case <-ctx.Done():
			}
			return
		}
		delay := w.backfillRetry
		if delay <= 0 {
			delay = imageUpdateWatcherBackfillRetry
		}
		retry := time.NewTimer(delay)
		select {
		case <-retry.C:
		case <-ctx.Done():
			retry.Stop()
			return
		}
	}
}

func (w *ImageUpdateWatcher) scanAdmissionReady(timer *time.Timer, ready, submitting bool) bool {
	if !ready || submitting || w.triggerGeneration.Load() == w.acknowledgedGeneration.Load() {
		return false
	}
	if remaining := time.Until(time.Unix(0, w.triggeredAt.Load()).Add(w.debounce)); remaining > 0 {
		timer.Reset(remaining)
		return false
	}
	return true
}

// scanEnvironmentIDs lists the daemons a scan must cover: the manager's own environment plus every
// docker-host environment it serves in-process. A failure to list them must not block the local scan.
func (w *ImageUpdateWatcher) scanEnvironmentIDs(ctx context.Context) []string {
	var ids []string
	if !w.localDockerDisabled {
		ids = append(ids, "0")
	}
	if w.environments == nil {
		return ids
	}
	hosts, err := w.environments.ListDockerHostEnvironments(ctx)
	if err != nil {
		slog.WarnContext(ctx, "Failed to list docker-host environments for image polling", "error", err)
		return ids
	}
	for environmentID := range hosts {
		ids = append(ids, environmentID)
	}
	slices.Sort(ids)
	return ids
}

func (w *ImageUpdateWatcher) submitTriggeredScan(ctx context.Context, generation uint64, submitted chan<- error) {
	var err error
	admitted := 0
	total := 0
	func() {
		defer concurrency.RecoverToError(&err, "image scan admission")
		envIDs := w.scanEnvironmentIDs(ctx)
		total = len(envIDs)
		for _, environmentID := range envIDs {
			if _, submitErr := w.coordinator.Submit(ctx, types.SchedulerRequest{JobID: w.Name(), EnvironmentID: environmentID, Trigger: "watcher"}); submitErr != nil {
				// A busy or unavailable environment must not stop the others from scanning.
				slog.WarnContext(ctx, "Failed to submit image scan", "environmentId", environmentID, "error", submitErr)
				err = errors.Join(err, submitErr)
				continue
			}
			admitted++
		}
	}()
	if err == nil || total == 0 || admitted > 0 {
		w.acknowledgedGeneration.Store(generation)
	}
	select {
	case submitted <- err:
	case <-ctx.Done():
	}
}

func (w *ImageUpdateWatcher) Stop(ctx context.Context) error {
	w.stopping.Store(true)
	w.stoppedOnce.Do(func() { close(w.stopped) })
	w.runMu.Lock()
	cancel, done := w.cancel, w.done
	w.runMu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *ImageUpdateWatcher) Trigger() {
	w.triggeredAt.Store(time.Now().UnixNano())
	w.triggerGeneration.Add(1)
	select {
	case w.trigger <- struct{}{}:
	default:
	}
}

func (w *ImageUpdateWatcher) RefreshSchedule() {
	select {
	case w.scheduleRefresh <- struct{}{}:
	default:
	}
}

func (w *ImageUpdateWatcher) RunNow(ctx context.Context) (err error) {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.stopped:
		return errors.New("image update watcher is not running")
	case <-w.metadataReady:
	}
	if !w.running.Load() {
		return errors.New("image update watcher is not running")
	}
	envID := envcontext.EnvironmentIDOrDefault(ctx)
	if run, executing := jobcontext.Run(ctx); executing {
		if run.EnvironmentID != "" && run.EnvironmentID != "0" && !envcontext.IsDockerHostTarget(ctx) {
			return nil
		}
		if run.Trigger == "scheduled" && run.EnvironmentID == "0" {
			w.submitScheduledDockerHosts(ctx)
			if w.localDockerDisabled {
				return nil
			}
		}
		if _, loaded := w.scanRunning.LoadOrStore(envID, struct{}{}); loaded {
			return common.Classify(common.ErrImageScanInProgress, errors.New("an image update check is already in progress"))
		}
		defer w.scanRunning.Delete(envID)
		defer concurrency.RecoverToError(&err, "image update scan worker")
		return w.executeScan(ctx)
	}
	if _, running := w.scanRunning.Load(envID); running {
		return common.Classify(common.ErrImageScanInProgress, errors.New("an image update check is already in progress"))
	}
	// A manual check runs against the environment the request was made for, so triggering it from a
	// docker-host environment's page scans that daemon instead of the manager's own.
	run, err := w.coordinator.Submit(ctx, types.SchedulerRequest{JobID: w.Name(), EnvironmentID: envID, Trigger: "manual"})
	if err != nil {
		return err
	}
	// Back off from 50 ms to 1 s so quick runs return fast without polling long scans hard.
	for attempt := 0; ; attempt++ {
		current, getErr := w.coordinator.Get(ctx, run.EnvironmentID, run.JobID, run.ID)
		if getErr != nil {
			return getErr
		}
		if current.Status.Terminal() || current.Status == types.RunStatusNeedsAttention {
			if current.Status == types.RunStatusSucceeded {
				return nil
			}
			return &types.SchedulerOutcomeError{Outcome: current.Outcome}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After((concurrency.Backoff{Base: 50 * time.Millisecond, Max: time.Second}).Delay(attempt)):
		case <-w.stopped:
			return errors.New("image update watcher stopped")
		}
	}
}

func (w *ImageUpdateWatcher) submitScheduledDockerHosts(ctx context.Context) {
	if !w.settingsService.GetBoolSetting(ctx, "pollingEnabled") || w.environments == nil {
		return
	}
	hosts, err := w.environments.ListDockerHostEnvironments(ctx)
	if err != nil {
		slog.WarnContext(ctx, "Failed to list docker-host environments for scheduled image polling", "error", err)
		return
	}
	ids := make([]string, 0, len(hosts))
	for environmentID := range hosts {
		if environmentID == "" || environmentID == "0" {
			continue
		}
		ids = append(ids, environmentID)
	}
	slices.Sort(ids)
	for _, environmentID := range ids {
		if _, submitErr := w.coordinator.Submit(ctx, types.SchedulerRequest{JobID: w.Name(), EnvironmentID: environmentID, Trigger: "scheduled"}); submitErr != nil {
			slog.WarnContext(ctx, "Failed to submit scheduled image scan", "environmentId", environmentID, "error", submitErr)
		}
	}
}

func (w *ImageUpdateWatcher) executeScan(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !w.settingsService.GetBoolSetting(ctx, "pollingEnabled") {
		slog.DebugContext(ctx, "image update watcher disabled; skipping image scan")
		return nil
	}

	slog.InfoContext(ctx, "image scan run started")
	outcome, err := w.imageUpdateService.RunImageCheck(ctx, types.ImageUpdateCheckRequest{All: true})
	if err != nil {
		return fmt.Errorf("image scan failed: %w", err)
	}
	slog.InfoContext(ctx, "image scan run completed", "status", outcome.Status, "message", outcome.Message)
	if outcome.Status != types.RunStatusSucceeded {
		return &types.SchedulerOutcomeError{Outcome: outcome}
	}
	return nil
}

func (w *ImageUpdateWatcher) backfillProjectImageRefs(ctx context.Context, attempt int) error {
	started := time.Now()
	count, err := w.projectService.BackfillProjectImageRefs(ctx)
	if err == nil {
		slog.InfoContext(ctx, "project image metadata backfill completed", "projects", count, "duration", time.Since(started), "attempt", attempt)
	} else if ctx.Err() == nil {
		slog.WarnContext(ctx, "project image metadata backfill failed; retrying", "projects", count, "duration", time.Since(started), "attempt", attempt, "retryIn", w.backfillRetry, "error", err)
	}
	return err
}

func (w *ImageUpdateWatcher) refreshSchedule(ctx context.Context) error {
	if !w.settingsService.GetBoolSetting(ctx, "pollingEnabled") {
		return w.coordinator.Install(ctx, w.Name(), "")
	}
	spec := w.settingsService.GetStringSetting(ctx, "pollingInterval")
	if _, err := cron.ParseStandard(spec); err != nil {
		slog.WarnContext(ctx, "invalid pollingInterval cron expression; using default schedule", "pollingInterval", spec, "error", err)
		spec = imageUpdateWatcherDefaultSchedule
	}
	return w.coordinator.Install(ctx, w.Name(), spec)
}
