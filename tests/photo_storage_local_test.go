package tests

import (
	"context"
	"os"
	"testing"

	"yap-algorithm/internal/adapters/storage"
	"yap-algorithm/internal/application"
)

const testStorageGatewayOrigin = "http://127.0.0.1:55329"

func localPhotoStorage(t *testing.T, direct application.PhotoStorage) application.PhotoStorage {
	t.Helper()
	key := os.Getenv("YAP_TEST_MEDIA_GATEWAY_KEY")
	if key == "" {
		return direct
	}
	if os.Getenv("YAP_SUPABASE_TEST_TARGET") != "stage7" {
		t.Fatal("gateway test requires isolated Supabase")
	}
	objects, err := storage.NewLeaseMedia(testStorageGatewayOrigin, os.Getenv("YAP_SUPABASE_LOCAL_ANON_KEY"), key)
	if err != nil {
		t.Fatal(err)
	}
	if err := objects.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	return objects
}
