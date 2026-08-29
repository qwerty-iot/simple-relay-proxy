package main

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyFileSHA256(t *testing.T) {
	path := filepath.Join(t.TempDir(), "archive.zip")
	content := []byte("trusted protoc archive")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(content)
	want := hex.EncodeToString(digest[:])
	if err := verifyFileSHA256(path, want); err != nil {
		t.Fatalf("verify matching digest: %v", err)
	}
	if err := verifyFileSHA256(path, strings.Repeat("0", 64)); err == nil {
		t.Fatal("verify accepted a mismatched digest")
	}
}

func TestDownloadVerifiesBeforePromotion(t *testing.T) {
	content := []byte("pinned archive bytes")
	digest := sha256.Sum256(content)
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		_, _ = response.Write(content)
	}))
	defer server.Close()

	destination := filepath.Join(t.TempDir(), "protoc.zip")
	if err := download(server.URL, destination, hex.EncodeToString(digest[:])); err != nil {
		t.Fatalf("download matching archive: %v", err)
	}
	if downloaded, err := os.ReadFile(destination); err != nil || string(downloaded) != string(content) {
		t.Fatalf("downloaded archive = %q, %v", downloaded, err)
	}

	rejected := filepath.Join(t.TempDir(), "rejected.zip")
	if err := download(server.URL, rejected, strings.Repeat("0", 64)); err == nil {
		t.Fatal("download promoted an archive with a mismatched digest")
	}
	if _, err := os.Stat(rejected); !os.IsNotExist(err) {
		t.Fatalf("rejected archive was promoted: %v", err)
	}
	if _, err := os.Stat(rejected + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("rejected temporary archive was retained: %v", err)
	}
}

func TestEveryProtocPlatformHasPinnedDigest(t *testing.T) {
	for _, platform := range []string{"win64", "linux-x86_64", "linux-aarch_64", "osx-universal_binary"} {
		digest := protocArchiveSHA256[platform]
		if len(digest) != 64 {
			t.Fatalf("%s digest length = %d, want 64", platform, len(digest))
		}
		if _, err := hex.DecodeString(digest); err != nil {
			t.Fatalf("%s digest is invalid: %v", platform, err)
		}
	}
}
