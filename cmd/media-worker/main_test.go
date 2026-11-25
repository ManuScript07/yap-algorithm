package main

import (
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
