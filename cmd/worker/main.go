// worker is an internal Supabase processor. It has no client-facing listener and
// does not apply migrations. Content and permissions remain owned by Supabase.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"yap-algorithm/internal/adapters/postgres"
	"yap-algorithm/internal/application"
	"yap-algorithm/internal/model"
)

const embeddingModel = "intfloat/multilingual-e5-small@614241f622f53c4eeff9890bdc4f31cfecc418b3:onnx-int8:query"
const idlePollInterval = 500 * time.Millisecond
const maxGatewayIdlePoll = 4 * time.Second

// Back off independently per lane so a database outage does not turn every
// idle poll into a new connection attempt, or synchronize retries across workers.
func nextFailureDelay(previous time.Duration) time.Duration {
	return min(max(idlePollInterval, 2*previous), 30*time.Second)
}

type config struct {
	DSN, ModelURL                      string
	GatewayURL, PublicKey, GatewayKey  string
	Concurrency, BatchSize             int
	DBMaxConns                         int
	Once, RetryFailed, EnqueueBackfill bool
	BackfillAfter                      string
	BackfillLimit                      int
	Vision                             bool
}

type recommendationProcessor struct {
	repo    *postgres.IndexRepository
	indexer application.BatchIndexer
	ranker  application.Personalizer
	cursor  int
}

func (p *recommendationProcessor) Once(ctx context.Context) (bool, error) {
	cursor, refresh, index, err := p.repo.ClaimNext(ctx, p.cursor, p.indexer.Size)
	if err != nil {
		return false, err
	}
	p.cursor = cursor
	if refresh != nil {
		return true, p.ranker.Process(ctx, *refresh)
	}
	if len(index) > 0 {
		return true, p.indexer.Process(ctx, index)
	}
	return false, nil
}

func run(ctx context.Context, options config) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	dsn, modelURL, concurrency := options.DSN, options.ModelURL, options.Concurrency
	once, retryFailed := options.Once, options.RetryFailed
	if options.BatchSize < 1 || options.BatchSize > 8 {
		return errors.New("batch size must be between 1 and 8")
	}
	if options.EnqueueBackfill && retryFailed {
		return errors.New("choose one maintenance action")
	}

	useGateway := options.GatewayKey != ""
	if useGateway && (dsn != "" || options.EnqueueBackfill || retryFailed) {
		return errors.New("gateway mode requires no database URL or operator controls")
	}
	if !useGateway && dsn == "" {
		return errors.New("DATABASE_URL is required")
	}
	if concurrency < 1 || concurrency > 8 {
		return errors.New("concurrency must be between 1 and 8")
	}
	connections := options.DBMaxConns
	if connections == 0 {
		connections = concurrency + 2
	}
	if connections < 1 || connections > 16 {
		return errors.New("database pool must contain 1..16 connections")
	}
	var repo *postgres.IndexRepository
	var err error
	if useGateway {
		repo, err = postgres.OpenRecommendationGateway(ctx, options.GatewayURL, options.PublicKey, options.GatewayKey, embeddingModel)
	} else {
		repo, err = postgres.OpenIndexRepository(ctx, dsn, embeddingModel, int32(connections))
	}
	if err != nil {
		return err
	}
	defer repo.Close()
	recommendations, err := repo.Recommendations(ctx)
	if err != nil {
		return err
	}
	if options.Vision {
		recommendations = recommendations.WithVision()
	}
	if options.EnqueueBackfill {
		result, err := repo.EnqueueBackfill(ctx, options.BackfillAfter, options.BackfillLimit)
		if err == nil {
			slog.Info("backfill_enqueued", "result", string(result))
		}
		return err
	}
	if retryFailed {
		count, err := recommendations.RetryFailed(ctx)
		if err == nil {
			slog.Info("failed_jobs_rescheduled", "jobs", count)
		}
		return err
	}
	encoder := model.New(modelURL, embeddingModel)
	indexer := application.BatchIndexer{Repository: repo, Encoder: encoder, Kind: "live", Size: options.BatchSize}
	backfill := application.BatchIndexer{Repository: repo, Encoder: encoder, Kind: "backfill", Size: options.BatchSize}
	interactive := application.Personalizer{Repository: recommendations.Lane(0)}
	scheduled := application.Personalizer{Repository: recommendations.Lane(1)}
	var workers sync.WaitGroup
	var failed atomic.Bool
	var keyRejected atomic.Bool
	for i := 0; i < concurrency; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			var pipeline application.Processor = &application.Pipeline{
				Processors: []application.Processor{interactive, indexer, interactive, scheduled, backfill},
			}
			if useGateway {
				pipeline = &recommendationProcessor{repo: repo, indexer: indexer, ranker: interactive}
			}
			var failureDelay time.Duration
			idleDelay := idlePollInterval
			for ctx.Err() == nil {
				jobCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
				worked, err := pipeline.Once(jobCtx)
				cancel()
				if errors.Is(err, application.ErrStorageKeyRejected) {
					keyRejected.Store(true)
					stop()
					return
				}
				if ctx.Err() != nil {
					return
				}
				wait := idleDelay
				if err != nil {
					failed.Store(true)
					failureDelay = nextFailureDelay(failureDelay)
					wait = failureDelay - rand.N(failureDelay/4)
					// Error values may contain connection details or user content.
					var pgErr *pgconn.PgError
					code := ""
					if errors.As(err, &pgErr) {
						code = pgErr.Code
					}
					slog.Warn("pipeline_job_failed", "sqlstate", code, "retry_in_ms", wait.Milliseconds())
				} else {
					failureDelay = 0
					if worked {
						idleDelay = idlePollInterval
					} else if useGateway {
						idleDelay = min(maxGatewayIdlePoll, idleDelay*2)
					}
				}
				if once && (!worked || err != nil) {
					return
				}
				if !worked || err != nil {
					select {
					case <-ctx.Done():
						return
					case <-time.After(wait):
					}
				}
			}
		}()
	}
	if once {
		workers.Wait()
		if keyRejected.Load() {
			return application.ErrStorageKeyRejected
		}
		if failed.Load() {
			return errors.New("one or more index jobs failed; see the private job queue")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return nil
	}
	// Cleanup has its own schedule, so a continuous backlog cannot starve it.
	cleanup := time.NewTicker(time.Minute)
	defer cleanup.Stop()
	diagnostics := time.NewTicker(30 * time.Second)
	defer diagnostics.Stop()
	for {
		select {
		case <-ctx.Done():
			workers.Wait()
			if keyRejected.Load() {
				return application.ErrStorageKeyRejected
			}
			return nil
		case <-diagnostics.C:
			snapshot, err := recommendations.Diagnostics(ctx)
			if err == nil {
				slog.Info("preparation_queues", "snapshot", string(snapshot))
			} else if ctx.Err() == nil {
				slog.Warn("preparation_diagnostics_failed")
			}
		case <-cleanup.C:
			if err := repo.Cleanup(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("index_cleanup_failed")
			}
			if err := recommendations.CleanupRecommendations(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("recommendation_cleanup_failed")
			}
		}
	}
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	concurrency := flag.Int("concurrency", 2, "parallel preparation tasks (1..8)")
	dbMaxConns := flag.Int("db-max-conns", 0, "maximum database connections (1..16, 0 uses concurrency + 2)")
	batchSize := flag.Int("batch-size", 4, "texts per model batch (1..8)")
	enqueueBackfill := flag.Bool("enqueue-backfill", false, "enqueue one bounded backfill range and exit")
	backfillAfter := flag.String("backfill-after", "", "exclusive post UUID cursor for backfill")
	backfillLimit := flag.Int("backfill-limit", 500, "posts to inspect for backfill (1..500)")
	once := flag.Bool("once", false, "process currently available jobs and exit")
	retryFailed := flag.Bool("retry-failed", false, "reschedule a bounded batch of exhausted jobs and exit")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	modelURL := os.Getenv("MODEL_URL")
	if modelURL == "" {
		modelURL = "http://127.0.0.1:8091"
	}
	if err := run(ctx, config{DSN: os.Getenv("DATABASE_URL"), ModelURL: modelURL,
		GatewayURL: os.Getenv("SUPABASE_URL"), PublicKey: os.Getenv("SUPABASE_PUBLISHABLE_KEY"),
		GatewayKey:  os.Getenv("RECOMMENDATION_GATEWAY_KEY"),
		Concurrency: *concurrency, DBMaxConns: *dbMaxConns, BatchSize: *batchSize, Once: *once,
		RetryFailed: *retryFailed, EnqueueBackfill: *enqueueBackfill, BackfillAfter: *backfillAfter,
		BackfillLimit: *backfillLimit, Vision: os.Getenv("YAP_VISION_PILOT") == "1"}); err != nil {
		slog.Error("worker_stopped", "error", err)
		os.Exit(1)
	}
}
