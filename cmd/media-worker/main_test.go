package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"yap-algorithm/internal/adapters/storage"
	"yap-algorithm/internal/application"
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

func TestRecoveringGatewayHonorsRetryAfterAndStopsForRejectedKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var calls int
	retryAfter := 1200 * time.Millisecond
	started := time.Now()
	run := recoveringGateway(func(context.Context) error {
		calls++
		if calls == 1 {
			return &storage.GatewayUnavailable{RetryAfter: retryAfter}
		}
		return application.ErrStorageKeyRejected
	})
	if err := run(ctx); !errors.Is(err, application.ErrStorageKeyRejected) || calls != 2 {
		t.Fatalf("expected retry then terminal key rejection, calls=%d err=%v", calls, err)
	}
	if time.Since(started) < retryAfter {
		t.Fatal("retried before Retry-After")
	}
}

func TestRecoveringGatewayCancelsPendingRetry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls int
	run := recoveringGateway(func(context.Context) error {
		calls++
		time.AfterFunc(50*time.Millisecond, cancel)
		return &storage.GatewayUnavailable{RetryAfter: time.Minute}
	})
	if err := run(ctx); err != nil || calls != 1 {
		t.Fatalf("stop caused a restart: calls=%d err=%v", calls, err)
	}
}

func TestGatewayReadinessSurfacesServerRetryDelay(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "17")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()
	gateway, err := storage.NewLeaseMedia(server.URL, "sb_publishable_test", strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	wait, temporary := temporaryGatewayFailure(gateway.Check(ctx))
	if !temporary || wait != 17*time.Second || calls.Load() != 1 {
		t.Fatalf("expected one request and server delay, wait=%v temporary=%v calls=%d", wait, temporary, calls.Load())
	}
}
