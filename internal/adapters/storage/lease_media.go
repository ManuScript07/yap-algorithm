package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"yap-algorithm/internal/application"
)

var gatewayKeyPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
var leaseIDPattern = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

type LeaseMedia struct {
	base, publicKey, workerKey string
	client                     *http.Client
}

func NewLeaseMedia(origin, publicKey, workerKey string) (*LeaseMedia, error) {
	if err := validateStorageOrigin(origin); err != nil {
		return nil, err
	}
	if err := validatePublishableKey(publicKey); err != nil {
		return nil, err
	}
	if !gatewayKeyPattern.MatchString(workerKey) {
		return nil, errors.New("invalid media Storage gateway key")
	}
	return &LeaseMedia{base: strings.TrimRight(origin, "/") + "/functions/v1/feed-worker-storage",
		publicKey: publicKey, workerKey: workerKey, client: storageHTTPClient(15 * time.Second)}, nil
}

func (s *LeaseMedia) Check(ctx context.Context) error {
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
		_, err = s.request(probe, http.MethodGet, "/ready/media", "", nil, http.StatusNoContent)
		cancel()
		if err == nil || errors.Is(err, application.ErrStorageKeyRejected) {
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

func (s *LeaseMedia) request(ctx context.Context, method, path, lease string, data []byte, status int) ([]byte, error) {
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
		return nil, errors.New("Storage gateway request failed")
	}
	defer response.Body.Close()
	if response.StatusCode == status && status == http.StatusOK {
		if method == http.MethodPost {
			const limit = 16 * 1024
			body, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
			if err != nil || len(body) > limit {
				return nil, errors.New("invalid media queue response")
			}
			return body, nil
		}
		return readPhoto(response.Body)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden {
		return nil, application.ErrStorageKeyRejected
	}
	if response.StatusCode != status {
		return nil, errors.New("Storage gateway operation failed")
	}
	return nil, nil
}
