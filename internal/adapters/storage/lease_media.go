package storage

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"yap-algorithm/internal/application"
)

var gatewayKeyPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
var leaseIDPattern = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

type WorkerGateway struct {
	base, publicKey, workerKey string
	client                     *http.Client
}

type LeaseMedia struct{ *WorkerGateway }

// GatewayUnavailable describes a temporary failure without including request details.
type GatewayUnavailable struct {
	RetryAfter time.Duration
}

func (*GatewayUnavailable) Error() string { return "Storage gateway temporarily unavailable" }

func gatewayRetryAfter(value string, now time.Time) time.Duration {
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		return time.Duration(min(seconds, 300)) * time.Second
	}
	if target, err := http.ParseTime(value); err == nil {
		return min(5*time.Minute, max(0, target.Sub(now)))
	}
	return 0
}

func NewWorkerGateway(origin, publicKey, workerKey string) (*WorkerGateway, error) {
	if err := validateStorageOrigin(origin); err != nil {
		return nil, err
	}
	if err := validatePublishableKey(publicKey); err != nil {
		return nil, err
	}
	if !gatewayKeyPattern.MatchString(workerKey) {
		return nil, errors.New("invalid worker gateway key")
	}
	return &WorkerGateway{base: strings.TrimRight(origin, "/") + "/functions/v1/feed-worker-storage",
		publicKey: publicKey, workerKey: workerKey, client: storageHTTPClient(15 * time.Second)}, nil
}

func NewLeaseMedia(origin, publicKey, workerKey string) (*LeaseMedia, error) {
	client, err := NewWorkerGateway(origin, publicKey, workerKey)
	if err != nil {
		return nil, err
	}
	return &LeaseMedia{client}, nil
}

func (s *WorkerGateway) Close() { s.client.CloseIdleConnections() }

func (s *WorkerGateway) RecommendationOperation(ctx context.Context, operation string, args map[string]any, result any) error {
	if !gatewayOperationPattern.MatchString(operation) {
		return errors.New("invalid recommendation operation")
	}
	body := []byte("{}")
	if args != nil {
		var err error
		body, err = json.Marshal(args)
		if err != nil {
			return err
		}
	}
	if len(body) > 512*1024 {
		return errors.New("recommendation request exceeds the gateway limit")
	}
	raw, err := s.request(ctx, http.MethodPost, "/queue/recommendations/"+operation, "", body, http.StatusOK)
	if err != nil {
		return err
	}
	if result != nil && json.Unmarshal(raw, result) != nil {
		return errors.New("invalid recommendation response")
	}
	return nil
}

var gatewayOperationPattern = regexp.MustCompile(`^[a-z-]+$`)

func (s *LeaseMedia) Check(ctx context.Context) error {
	return retryGatewayProbe(ctx, func(probe context.Context) error {
		_, err := s.request(probe, http.MethodGet, "/ready/media", "", nil, http.StatusNoContent)
		return err
	})
}

func (s *WorkerGateway) RecommendationContract(ctx context.Context, result any) error {
	return retryGatewayProbe(ctx, func(probe context.Context) error {
		return s.RecommendationOperation(probe, "contract", nil, result)
	})
}

func retryGatewayProbe(ctx context.Context, check func(context.Context) error) error {
	var err error
	for _, delay := range []time.Duration{0, 250 * time.Millisecond, time.Second} {
		if delay > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
		}
		probe, cancel := context.WithTimeout(ctx, 8*time.Second)
		err = check(probe)
		cancel()
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			err = &GatewayUnavailable{}
		}
		var unavailable *GatewayUnavailable
		if err == nil || errors.Is(err, application.ErrStorageKeyRejected) ||
			errors.As(err, &unavailable) && unavailable.RetryAfter > 0 {
			return err
		}
	}
	return err
}

func (s *LeaseMedia) DownloadSource(ctx context.Context, job application.PhotoJob) ([]byte, error) {
	return s.photoRequest(ctx, http.MethodGet, "/source", job, nil, http.StatusOK)
}

func (s *LeaseMedia) UploadDerivatives(ctx context.Context, job application.PhotoJob, photo application.PreparedPhoto) error {
	if _, err := s.photoRequest(ctx, http.MethodPut, "/image", job, photo.Image, http.StatusCreated); err != nil {
		return err
	}
	_, err := s.photoRequest(ctx, http.MethodPut, "/thumbnail", job, photo.Thumbnail, http.StatusCreated)
	return err
}

func (s *LeaseMedia) DeleteObject(ctx context.Context, job application.MediaCleanupJob) error {
	if !leaseIDPattern.MatchString(job.Lease) {
		return errors.New("invalid cleanup lease")
	}
	_, err := s.request(ctx, http.MethodDelete, "/cleanup", job.Lease, nil, http.StatusNoContent)
	return err
}

func (s *LeaseMedia) photoRequest(ctx context.Context, method, operation string, job application.PhotoJob, data []byte, status int) ([]byte, error) {
	if !leaseIDPattern.MatchString(job.ID) || !leaseIDPattern.MatchString(job.Lease) {
		return nil, errors.New("invalid photo lease")
	}
	if method == http.MethodPut && (len(data) == 0 || len(data) > application.MaxPhotoBytes) {
		return nil, application.ErrInvalidPhoto
	}
	return s.request(ctx, method, operation+"/"+job.ID, job.Lease, data, status)
}

func (s *WorkerGateway) request(ctx context.Context, method, path, lease string, data []byte, status int) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, s.base+path, bytes.NewReader(data))
	if err != nil {
		return nil, errors.New("cannot create Storage gateway request")
	}
	req.Header.Set("apikey", s.publicKey)
	req.Header.Set("X-Feed-Worker-Key", s.workerKey)
	if lease != "" {
		req.Header.Set("X-Feed-Lease", lease)
	}
	if method == http.MethodPut {
		req.Header.Set("Content-Type", "image/jpeg")
	} else if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	response, err := s.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var verification *tls.CertificateVerificationError
		if errors.As(err, &verification) {
			return nil, errors.New("Storage gateway TLS certificate rejected")
		}
		return nil, &GatewayUnavailable{}
	}
	defer response.Body.Close()
	if response.StatusCode == status && status == http.StatusOK {
		if method == http.MethodPost {
			var limit int64 = 16 * 1024
			if path == "/queue/recommendations/candidates" {
				limit = 16 * 1024 * 1024
			} else if strings.HasPrefix(path, "/queue/recommendations/") {
				limit = 1024 * 1024
			}
			body, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
			if err != nil || int64(len(body)) > limit {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				// An interrupted control response can leave the outcome unknown.
				// Let the caller recover the session without accepting a partial reply.
				return nil, &GatewayUnavailable{RetryAfter: gatewayRetryAfter(response.Header.Get("Retry-After"), time.Now())}
			}
			return body, nil
		}
		return readPhoto(response.Body)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden {
		return nil, application.ErrStorageKeyRejected
	}
	if response.StatusCode == http.StatusRequestTimeout || response.StatusCode == http.StatusTooManyRequests ||
		response.StatusCode >= http.StatusInternalServerError && response.StatusCode <= 599 {
		return nil, &GatewayUnavailable{RetryAfter: gatewayRetryAfter(response.Header.Get("Retry-After"), time.Now())}
	}
	if response.StatusCode != status {
		return nil, errors.New("Storage gateway operation failed")
	}
	return nil, nil
}
