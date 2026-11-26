// media-worker is separate from semantic indexing: image decoding has its own
// small concurrency/memory budget and narrowly scoped Storage/database identity.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"yap-algorithm/internal/adapters/photo"
	"yap-algorithm/internal/adapters/postgres"
	"yap-algorithm/internal/adapters/storage"
	"yap-algorithm/internal/application"
)

const mediaJobTimeout = 90 * time.Second
const initialPollDelay = 500 * time.Millisecond
const maxGatewayPollDelay = 4 * time.Second

var errTokenExpiring = errors.New("renew the media Storage JWT before restarting")

func mediaJobDeadline(now, expiresAt time.Time) (time.Time, error) {
	deadline := now.Add(mediaJobTimeout)
	if !expiresAt.IsZero() && !deadline.Before(expiresAt) {
		return time.Time{}, errTokenExpiring
	}
	return deadline, nil
}

type workerRepository interface {
	application.MediaResults
	Maintenance(context.Context, bool) error
	Register(context.Context, int) error
	Heartbeat(context.Context) error
	Unregister(context.Context) error
	Snapshot(context.Context) (json.RawMessage, error)
	PoolUsage() map[string]int64
	Close()
}

type workerBackend struct {
	repo      workerRepository
	objects   application.PhotoStorage
	expiresAt time.Time
}

func openWorkerBackend(ctx context.Context, concurrency int, controlOnly bool) (workerBackend, error) {
	origin, publicKey := os.Getenv("SUPABASE_URL"), os.Getenv("SUPABASE_PUBLISHABLE_KEY")
	token, gatewayKey := os.Getenv("MEDIA_STORAGE_TOKEN"), os.Getenv("MEDIA_STORAGE_GATEWAY_KEY")
	dsn := os.Getenv("MEDIA_DATABASE_URL")
	if gatewayKey != "" {
		if token != "" || dsn != "" {
			return workerBackend{}, errors.New("media gateway requires only its dedicated key and publishable key")
		}
		objects, err := storage.NewLeaseMedia(origin, publicKey, gatewayKey)
		if err != nil {
			return workerBackend{}, err
		}
		repo, err := storage.OpenMediaQueue(ctx, objects)
		if err != nil {
			objects.Close()
			return workerBackend{}, err
		}
		return workerBackend{repo: repo, objects: objects}, nil
	}
	repo, err := postgres.OpenMediaRepository(ctx, dsn, int32(concurrency+1))
	if err != nil {
		return workerBackend{}, err
	}
	if controlOnly {
		return workerBackend{repo: repo}, nil
	}
	objects, err := storage.NewMedia(origin, publicKey, token)
	if err != nil {
		repo.Close()
		return workerBackend{}, err
	}
	return workerBackend{repo: repo, objects: objects, expiresAt: objects.TokenExpiresAt()}, nil
}

type gatewayProcessor struct {
	queue        *storage.MediaQueue
	objects      application.PhotoStorage
	cleanupFirst bool
	drain        bool
}

func (p *gatewayProcessor) Once(ctx context.Context) (bool, error) {
	work, err := p.queue.Claim(ctx, p.cleanupFirst)
	if err != nil {
		return false, err
	}
	if work == nil {
		p.cleanupFirst = !p.cleanupFirst
		if !p.drain {
			return false, nil
		}
		work, err = p.queue.Claim(ctx, p.cleanupFirst)
		if err != nil || work == nil {
			return false, err
		}
	}
	p.cleanupFirst = work.Photo != nil
	if work.Photo != nil {
		return true, application.ProcessPhoto(ctx, p.queue, p.objects, photo.Processor{}, *work.Photo)
	}
	return true, application.ProcessMediaCleanup(ctx, p.queue, p.objects, *work.Cleanup)
}

func (b workerBackend) processor(drain bool) (application.Processor, time.Duration) {
	if queue, ok := b.repo.(*storage.MediaQueue); ok {
		return &gatewayProcessor{queue: queue, objects: b.objects, drain: drain}, maxGatewayPollDelay
	}
	repo := b.repo.(*postgres.MediaRepository)
	return &application.Pipeline{Processors: []application.Processor{
		application.PhotoProcessor{Repository: repo, Storage: b.objects, Preparer: photo.Processor{}},
		application.MediaCleaner{Repository: repo, Storage: b.objects},
	}}, initialPollDelay
}

func run(parent context.Context, concurrency int, once, retry, status bool) error {
	ctx, stopWorker := context.WithCancelCause(parent)
	defer stopWorker(nil)
	if concurrency < 1 || concurrency > 2 {
		return errors.New("media concurrency must be 1..2")
	}
	backend, err := openWorkerBackend(ctx, concurrency, retry || status)
	if err != nil {
		return err
	}
	repo := backend.repo
	defer repo.Close()
	if retry {
		return repo.Maintenance(ctx, true)
	}
	if status {
		snapshot, err := repo.Snapshot(ctx)
		if err == nil {
			slog.Info("media_queue_status", "queue", snapshot)
		}
		return err
	}
	expiresAt := backend.expiresAt
	if _, err := mediaJobDeadline(time.Now(), expiresAt); err != nil {
		return err
	}
	if err := repo.Register(ctx, concurrency); err != nil {
		return err
	}
	defer func() {
		release, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer stop()
		_ = repo.Unregister(release)
	}()
	var workers sync.WaitGroup
	var failed atomic.Bool
	_, gateway := repo.(*storage.MediaQueue)
	reconnect := gateway && !once
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		timer := time.NewTicker(5 * time.Second)
		defer timer.Stop()
		var ticks int
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				if err := repo.Heartbeat(ctx); err != nil {
					if ctx.Err() == nil {
						stopWorker(err)
					}
					return
				}
				ticks++
				if ticks%6 == 0 {
					if snapshot, err := repo.Snapshot(ctx); err == nil {
						var memory runtime.MemStats
						runtime.ReadMemStats(&memory)
						slog.Info("media_queue_status", "queue", snapshot, "go_heap_bytes", memory.HeapAlloc,
							"go_sys_bytes", memory.Sys, "goroutines", runtime.NumGoroutine(), "db_pool", repo.PoolUsage())
					}
				}
			}
		}
	}()
	defer func() { stopWorker(nil); <-heartbeatDone }()
	for i := 0; i < concurrency; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			pipeline, maxPollDelay := backend.processor(once)
			pollDelay := initialPollDelay
			for ctx.Err() == nil {
				deadline, err := mediaJobDeadline(time.Now(), expiresAt)
				if err != nil {
					stopWorker(err)
					return
				}
				jobCtx, cancel := context.WithDeadline(ctx, deadline)
				worked, err := pipeline.Once(jobCtx)
				cancel()
				if shouldEndSession(err, reconnect) {
					stopWorker(err)
					return
				}
				if err != nil && ctx.Err() == nil {
					failed.Store(true)
					slog.Warn("media_job_failed")
				}
				if once && (!worked || err != nil) {
					return
				}
				if worked && err == nil {
					pollDelay = initialPollDelay
				} else {
					select {
					case <-ctx.Done():
						return
					case <-time.After(pollDelay):
					}
					pollDelay = min(maxPollDelay, 2*pollDelay)
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { workers.Wait(); close(done) }()
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			if parent.Err() != nil {
				return nil
			}
			if err := context.Cause(ctx); err != nil {
				return err
			}
			if once && failed.Load() {
				return errors.New("one or more media jobs failed")
			}
			return nil
		case <-ticker.C:
			if err := repo.Maintenance(ctx, false); err != nil && ctx.Err() == nil {
				if shouldEndSession(err, reconnect) {
					stopWorker(err)
				} else {
					slog.Warn("media_maintenance_failed")
				}
			}
		}
	}
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	concurrency := flag.Int("concurrency", 1, "parallel photo/cleanup tasks (1..2)")
	once := flag.Bool("once", false, "drain available jobs and exit")
	retry := flag.Bool("retry-failed", false, "reschedule a bounded batch of exhausted jobs and exit")
	status := flag.Bool("status", false, "print aggregate queue diagnostics and exit")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	session := func(ctx context.Context) error { return run(ctx, *concurrency, *once, *retry, *status) }
	start := session
	if !*once && !*retry && !*status && os.Getenv("MEDIA_STORAGE_GATEWAY_KEY") != "" {
		start = recoveringGateway(session)
	}
	if err := start(ctx); err != nil {
		slog.Error("media_worker_stopped", "error", err)
		os.Exit(1)
	}
}
