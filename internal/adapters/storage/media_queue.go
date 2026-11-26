package storage

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"yap-algorithm/internal/application"
	"yap-algorithm/internal/domain"
)

var (
	ErrMediaRegistrationLost = errors.New("media worker registration lost")
	ErrMediaWorkerBusy       = errors.New("media worker budget is unavailable")
)

type MediaQueue struct {
	gateway  *LeaseMedia
	workerID string // Set during registration, before starting processors.
}

type MediaWork struct {
	Photo   *application.PhotoJob        `json:"photo"`
	Cleanup *application.MediaCleanupJob `json:"cleanup"`
}

func OpenMediaQueue(ctx context.Context, gateway *LeaseMedia) (*MediaQueue, error) {
	if err := gateway.Check(ctx); err != nil {
		return nil, err
	}
	queue := &MediaQueue{gateway: gateway}
	var contract json.RawMessage
	if err := queue.call(ctx, "contract", nil, &contract); err != nil {
		return nil, err
	}
	if !application.ValidMediaContract(contract) {
		return nil, errors.New("media processor contract mismatch")
	}
	return queue, nil
}

func (q *MediaQueue) call(ctx context.Context, action string, args map[string]any, out any) error {
	data, err := json.Marshal(args)
	if err != nil {
		return err
	}
	if args == nil {
		data = []byte("{}")
	}
	raw, err := q.gateway.request(ctx, http.MethodPost, "/queue/media/"+action, "", data, http.StatusOK)
	if err != nil {
		return err
	}
	if out != nil && json.Unmarshal(raw, out) != nil {
		return errors.New("invalid media queue response")
	}
	return nil
}

func (q *MediaQueue) Register(ctx context.Context, concurrency int) error {
	id := domain.UUID()
	var accepted bool
	if err := q.call(ctx, "register", map[string]any{
		"requested_worker": id, "requested_concurrency": concurrency,
	}, &accepted); err != nil {
		return err
	}
	if !accepted {
		return ErrMediaWorkerBusy
	}
	q.workerID = id
	return nil
}

func (q *MediaQueue) Heartbeat(ctx context.Context) error {
	var active bool
	if err := q.call(ctx, "heartbeat", map[string]any{"requested_worker": q.workerID}, &active); err != nil {
		return err
	}
	if !active {
		return ErrMediaRegistrationLost
	}
	return nil
}

func (q *MediaQueue) Unregister(ctx context.Context) error {
	if q.workerID == "" {
		return nil
	}
	return q.call(ctx, "unregister", map[string]any{"requested_worker": q.workerID}, nil)
}

func (q *MediaQueue) Claim(ctx context.Context, cleanupFirst bool) (*MediaWork, error) {
	var job *MediaWork
	err := q.call(ctx, "claim", map[string]any{
		"requested_worker": q.workerID, "requested_cleanup_first": cleanupFirst,
	}, &job)
	if err == nil && job != nil && ((job.Photo == nil) == (job.Cleanup == nil)) {
		return nil, errors.New("invalid media job")
	}
	return job, err
}

func (q *MediaQueue) CompletePhoto(ctx context.Context, job application.PhotoJob, photo application.PreparedPhoto) (bool, error) {
	var accepted bool
	err := q.call(ctx, "complete", map[string]any{
		"requested_photo": job.ID, "requested_lease": job.Lease, "requested_result": photo.Result(),
	}, &accepted)
	return accepted, err
}

func (q *MediaQueue) FailPhoto(ctx context.Context, job application.PhotoJob, invalid bool) error {
	return q.call(ctx, "fail", map[string]any{
		"requested_photo": job.ID, "requested_lease": job.Lease, "requested_flag": invalid,
	}, nil)
}

func (q *MediaQueue) CompleteCleanup(ctx context.Context, job application.MediaCleanupJob, succeeded bool) error {
	var accepted bool
	err := q.call(ctx, "cleanup", map[string]any{"requested_lease": job.Lease, "requested_flag": succeeded}, &accepted)
	if err == nil && succeeded && !accepted {
		return errors.New("physical removal not confirmed or cleanup lease expired")
	}
	return err
}

func (q *MediaQueue) Maintenance(ctx context.Context, retry bool) error {
	return q.call(ctx, "maintenance", map[string]any{"requested_flag": retry}, nil)
}

func (q *MediaQueue) Snapshot(ctx context.Context) (json.RawMessage, error) {
	var out json.RawMessage
	err := q.call(ctx, "snapshot", nil, &out)
	return out, err
}

func (q *MediaQueue) PoolUsage() map[string]int64 {
	return map[string]int64{"open": 0, "acquired": 0, "max": 0}
}
func (q *MediaQueue) Close() { q.gateway.client.CloseIdleConnections() }
