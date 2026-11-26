package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMediaJobDeadlineReservesTheFullProcessingWindow(t *testing.T) {
	now := time.Unix(1000, 0)
	expiry := now.Add(mediaJobTimeout)
	for _, expiresAt := range []time.Time{now, expiry.Add(-time.Second), expiry} {
		if _, err := mediaJobDeadline(now, expiresAt); err != errTokenExpiring {
			t.Fatalf("expected renewal before claiming, got %v", err)
		}
	}
	deadline, err := mediaJobDeadline(now, expiry.Add(time.Nanosecond))
	if err != nil || !deadline.Equal(expiry) {
		t.Fatalf("unexpected job deadline %v: %v", deadline, err)
	}
}

func TestGatewayWorkerReducesEmptyPolls(t *testing.T) {
	if testing.Short() {
		t.Skip("measures real polling intervals")
	}
	var claims atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch strings.TrimPrefix(r.URL.Path, "/functions/v1/feed-worker-storage/") {
		case "ready/media":
			w.WriteHeader(http.StatusNoContent)
		case "queue/media/contract":
			_, _ = io.WriteString(w, `{"version":1,"processor":"jpeg-v1","max_bytes":5242880,"capacity_version":1}`)
		case "queue/media/register", "queue/media/heartbeat":
			_, _ = io.WriteString(w, "true")
		case "queue/media/claim":
			claims.Add(1)
			_, _ = io.WriteString(w, "null")
		case "queue/media/unregister":
			_, _ = io.WriteString(w, "null")
		default:
			t.Error("unexpected background request")
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	t.Setenv("SUPABASE_URL", server.URL)
	t.Setenv("SUPABASE_PUBLISHABLE_KEY", "sb_publishable_test")
	t.Setenv("MEDIA_STORAGE_GATEWAY_KEY", strings.Repeat("a", 64))
	t.Setenv("MEDIA_DATABASE_URL", "")
	t.Setenv("MEDIA_STORAGE_TOKEN", "")
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := run(ctx, 1, false, false, false); err != nil {
		t.Fatal(err)
	}
	if n := claims.Load(); n < 4 || n > 5 {
		t.Fatalf("expected 4–5 empty claims in 8 seconds, got %d", n)
	}
	t.Logf("%d empty claims in 8 seconds", claims.Load())
}
