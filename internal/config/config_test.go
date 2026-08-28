package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestWriteAndLoadSample(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := WriteSample(path, false); err != nil {
		t.Fatalf("WriteSample() error = %v", err)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if loaded.Server != "srp.qwerty-iot.com" || loaded.Listen.Lifetime != "4h" || len(loaded.Listen.Routes) != 2 {
		t.Fatalf("Load() = %#v", loaded)
	}
	if loaded.Secret != "" || strings.Contains(Sample, "srp_") {
		t.Fatal("sample configuration must not contain a Connection Key")
	}
	if err := WriteSample(path, false); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("second WriteSample() error = %v, want already exists", err)
	}
	if err := WriteSample(path, true); err != nil {
		t.Fatalf("forced WriteSample() error = %v", err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("sample mode = %o, want 600", info.Mode().Perm())
		}
	}
}

func TestLoadRejectsUnknownFields(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("server: example.com\nunknown: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "field unknown") {
		t.Fatalf("Load() error = %v, want unknown-field error", err)
	}
}
