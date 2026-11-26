package main

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"yap-algorithm/internal/adapters/storage"
	"yap-algorithm/internal/application"
)

func temporaryGatewayFailure(err error) (time.Duration, bool) {
	if errors.Is(err, application.ErrStorageKeyRejected) {
		return 0, false
	}
	var unavailable *storage.GatewayUnavailable
	if errors.As(err, &unavailable) {
		return unavailable.RetryAfter, true
	}
	return 0, errors.Is(err, storage.ErrMediaRegistrationLost) || errors.Is(err, storage.ErrMediaWorkerBusy)
}

func shouldEndSession(err error, reconnect bool) bool {
	if errors.Is(err, application.ErrStorageKeyRejected) {
		return true
	}
	_, temporary := temporaryGatewayFailure(err)
	return reconnect && temporary
}

func recoveringGateway(session func(context.Context) error) func(context.Context) error {
	return func(ctx context.Context) error {
		delay := time.Second
		for ctx.Err() == nil {
			started := time.Now()
			err := session(ctx)
			if ctx.Err() != nil {
				return nil
			}
			retryAfter, temporary := temporaryGatewayFailure(err)
			if !temporary {
				return err
			}
			if time.Since(started) >= time.Minute {
				delay = time.Second
			}
			jitteredDelay := time.Duration(float64(delay) * (0.8 + 0.2*rand.Float64()))
			wait := max(retryAfter, jitteredDelay)
			slog.Warn("media_gateway_reconnecting", "retry_in_ms", wait.Milliseconds())
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
			delay = min(2*delay, 30*time.Second)
		}
		return nil
	}
}
