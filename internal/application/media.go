package application

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

const MaxPhotoBytes = 5 * 1024 * 1024

var ErrInvalidPhoto = errors.New("invalid photo")
var ErrStorageKeyRejected = errors.New("worker Storage key rejected")

type PhotoJob struct {
	ID            string `json:"id"`
	Lease         string `json:"lease"`
	SourcePath    string `json:"source_path"`
	ImagePath     string `json:"image_path"`
	ThumbnailPath string `json:"thumbnail_path"`
	DeclaredBytes int    `json:"declared_bytes"`
	DeclaredMIME  string `json:"declared_mime"`
}

type PreparedPhoto struct {
	Image, Thumbnail []byte
	Width, Height    int
	SHA256           string
}

func (p PreparedPhoto) Result() map[string]any {
	return map[string]any{"width": p.Width, "height": p.Height, "image_bytes": len(p.Image),
		"thumbnail_bytes": len(p.Thumbnail), "sha256": p.SHA256}
}

func ValidMediaContract(raw []byte) bool {
	var contract struct {
		Version   int    `json:"version"`
		Processor string `json:"processor"`
		MaxBytes  int    `json:"max_bytes"`
		Capacity  int    `json:"capacity_version"`
	}
	return json.Unmarshal(raw, &contract) == nil && contract.Version == 1 &&
		contract.Processor == "jpeg-v1" && contract.MaxBytes == MaxPhotoBytes && contract.Capacity == 1
}

type MediaCleanupJob struct {
	Bucket string `json:"bucket"`
	Path   string `json:"path"`
	Lease  string `json:"lease"`
}

type MediaResults interface {
	CompletePhoto(context.Context, PhotoJob, PreparedPhoto) (bool, error)
	FailPhoto(context.Context, PhotoJob, bool) error
	CompleteCleanup(context.Context, MediaCleanupJob, bool) error
}

type MediaRepository interface {
	MediaResults
	ClaimPhoto(context.Context) (PhotoJob, bool, error)
	ClaimCleanup(context.Context) (MediaCleanupJob, bool, error)
	Maintenance(context.Context, bool) error
}

type PhotoStorage interface {
	DownloadSource(context.Context, PhotoJob) ([]byte, error)
	UploadDerivatives(context.Context, PhotoJob, PreparedPhoto) error
	DeleteObject(context.Context, MediaCleanupJob) error
}

type PhotoPreparer interface {
	Prepare(context.Context, []byte, string) (PreparedPhoto, error)
}

type PhotoProcessor struct {
	Repository MediaRepository
	Storage    PhotoStorage
	Preparer   PhotoPreparer
}

func (p PhotoProcessor) Once(ctx context.Context) (bool, error) {
	job, found, err := p.Repository.ClaimPhoto(ctx)
	if err != nil || !found {
		return false, err
	}
	return true, ProcessPhoto(ctx, p.Repository, p.Storage, p.Preparer, job)
}

func ProcessPhoto(ctx context.Context, results MediaResults, storage PhotoStorage, preparer PhotoPreparer, job PhotoJob) error {
	data, err := storage.DownloadSource(ctx, job)
	if err == nil && (len(data) != job.DeclaredBytes || len(data) > MaxPhotoBytes) {
		err = ErrInvalidPhoto
	}
	var photo PreparedPhoto
	if err == nil {
		photo, err = preparer.Prepare(ctx, data, job.DeclaredMIME)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = storage.UploadDerivatives(ctx, job, photo)
	}
	if err == nil {
		_, err = results.CompletePhoto(ctx, job, photo)
	}
	if err != nil && ctx.Err() == nil && !errors.Is(err, ErrStorageKeyRejected) {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		releaseErr := results.FailPhoto(releaseCtx, job, errors.Is(err, ErrInvalidPhoto))
		cancel()
		if releaseErr != nil {
			return errors.Join(err, errors.New("photo lease release failed"))
		}
		// Invalid content is a terminal result, not a retryable worker outage.
		if errors.Is(err, ErrInvalidPhoto) {
			return nil
		}
	}
	return err
}

type MediaCleaner struct {
	Repository MediaRepository
	Storage    PhotoStorage
}

func (p MediaCleaner) Once(ctx context.Context) (bool, error) {
	job, found, err := p.Repository.ClaimCleanup(ctx)
	if err != nil || !found {
		return false, err
	}
	return true, ProcessMediaCleanup(ctx, p.Repository, p.Storage, job)
}

func ProcessMediaCleanup(ctx context.Context, results MediaResults, storage PhotoStorage, job MediaCleanupJob) error {
	err := storage.DeleteObject(ctx, job)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, ErrStorageKeyRejected) {
		return err
	}
	completeErr := results.CompleteCleanup(ctx, job, err == nil)
	if completeErr != nil {
		return errors.Join(err, completeErr)
	}
	return err
}
