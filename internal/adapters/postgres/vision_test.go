package postgres

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"yap-algorithm/internal/adapters/storage"
	"yap-algorithm/internal/application"
	"yap-algorithm/internal/ranking"
)

func TestMergeVisionPreservesCandidateBudgetAndVersion(t *testing.T) {
	base := make([]ranking.Candidate, 1200)
	for i := range base {
		base[i] = ranking.Candidate{ID: fmt.Sprintf("base-%d", i), PostVersion: 2, Sources: []string{"fresh"}}
	}
	base[1].Embedding = []float64{1}
	visual := []ranking.Candidate{
		{ID: "base-0", PostVersion: 1, Visual: 0.9},
		{ID: "base-1", PostVersion: 2, Visual: 0.9},
		{ID: "base-2", PostVersion: 2, Visual: 0.7, Embedding: []float64{2}},
		{ID: "base-2", PostVersion: 2, Visual: 0.6},
		{ID: "new", PostVersion: 1, Visual: 0.8},
	}
	merged := mergeVision(base, visual)
	if len(merged) != 1200 || merged[0].Visual != 0 || merged[1].Visual != 0.9 || merged[1].Embedding[0] != 1 ||
		merged[2].Visual != 0.7 || len(merged[2].Sources) != 2 || merged[2].Embedding[0] != 2 || merged[1199].ID != "new" {
		t.Fatalf("bad vision merge: %v %v %v, tail=%v, count=%d", merged[0], merged[1], merged[2], merged[1199], len(merged))
	}
}

func TestLoadProfileOnlyRequestsVisionWhenAllowed(t *testing.T) {
	for _, test := range []struct {
		name, profileField string
		wantVision         int32
	}{
		{name: "off", profileField: `,"vision_allowed":false`},
		{name: "allowed", profileField: `,"vision_allowed":true`, wantVision: 1},
		{name: "older server", wantVision: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var visionRequests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/functions/v1/feed-worker-storage/queue/recommendations/profile":
					fmt.Fprint(w, `{"epoch":1,"revision":1,"at":"2026-11-26T00:00:00Z"`+test.profileField+"}")
				case "/functions/v1/feed-worker-storage/queue/recommendations/vision":
					visionRequests.Add(1)
					fmt.Fprint(w, "null")
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			gateway, err := storage.NewWorkerGateway(server.URL, "sb_publishable_test", strings.Repeat("a", 64))
			if err != nil {
				t.Fatal(err)
			}
			defer gateway.Close()
			repo := &RecommendationRepository{gateway: gateway, vision: true}
			if _, err := repo.LoadProfile(context.Background(), application.RefreshJob{}); err != nil {
				t.Fatal(err)
			}
			if got := visionRequests.Load(); got != test.wantVision {
				t.Fatalf("got %d vision requests, want %d", got, test.wantVision)
			}
		})
	}
}
