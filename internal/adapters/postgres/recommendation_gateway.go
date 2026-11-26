package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"yap-algorithm/internal/adapters/storage"
	"yap-algorithm/internal/application"
)

func OpenRecommendationGateway(ctx context.Context, origin, publicKey, workerKey, model string) (*IndexRepository, error) {
	gateway, err := storage.NewWorkerGateway(origin, publicKey, workerKey)
	if err != nil {
		return nil, err
	}
	var contracts struct {
		Index           json.RawMessage `json:"index"`
		Personalization json.RawMessage `json:"personalization"`
	}
	if err := gateway.RecommendationContract(ctx, &contracts); err != nil {
		gateway.Close()
		return nil, err
	}
	if !validIndexContract(contracts.Index, model) {
		gateway.Close()
		return nil, errors.New("gateway pipeline contract/model mismatch")
	}
	return &IndexRepository{model: model, gateway: gateway, gatewayPersonalization: contracts.Personalization}, nil
}

func (r *IndexRepository) ClaimNext(ctx context.Context, cursor, size int) (int, *application.RefreshJob, []application.IndexJob, error) {
	if r.gateway == nil {
		return cursor, nil, nil, errors.New("combined claim requires the gateway")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var work struct {
		Cursor  *int `json:"cursor"`
		Refresh *struct {
			UserID string `json:"user_id"`
			Lease  string `json:"lease"`
		} `json:"refresh"`
		Index []struct {
			ID      int64  `json:"id"`
			Lease   string `json:"lease"`
			PostID  string `json:"post_id"`
			Version int    `json:"post_version"`
			Text    string `json:"text"`
		} `json:"index"`
	}
	err := r.gateway.RecommendationOperation(ctx, "claim", map[string]any{
		"requested_cursor": cursor, "requested_limit": size,
	}, &work)
	if err != nil {
		return cursor, nil, nil, err
	}
	if work.Cursor == nil || *work.Cursor < 0 || *work.Cursor > 4 || len(work.Index) > size ||
		(work.Refresh != nil && len(work.Index) > 0) {
		return cursor, nil, nil, errors.New("invalid combined claim result")
	}
	var refresh *application.RefreshJob
	if work.Refresh != nil {
		refresh = &application.RefreshJob{UserID: work.Refresh.UserID, Lease: work.Refresh.Lease}
	}
	var index []application.IndexJob
	for _, job := range work.Index {
		index = append(index, application.IndexJob{
			ID: job.ID, Lease: job.Lease, PostID: job.PostID, Version: job.Version, Text: job.Text,
		})
	}
	return *work.Cursor, refresh, index, nil
}
