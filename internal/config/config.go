package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

type TLS struct {
	CAFile             string `yaml:"ca_file"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify"`
	Plaintext          bool   `yaml:"plaintext"`
}

type Listen struct {
	Lifetime string  `yaml:"lifetime"`
	Routes   []Route `yaml:"routes"`
}

type File struct {
	Server        string `yaml:"server"`
	TLS           TLS    `yaml:"tls"`
	EnrollmentKey string `yaml:"enrollment_key"`
	Secret        string `yaml:"secret"`
	Listen        Listen `yaml:"listen"`
}

func Load(path string) (File, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return File{}, fmt.Errorf("read config %q: %w", path, err)
	}
	var cfg File
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		return File{}, fmt.Errorf("parse config %q: %w", path, err)
	}
	return cfg, nil
}

const Sample = `# Simple Relay Proxy client configuration.
# This file is only loaded when --config is supplied.
server: srp.qwerty-iot.com
tls:
  ca_file: ""
  insecure_skip_verify: false
  plaintext: false

# Optional key required by servers configured to restrict session creation.
enrollment_key: ""

# Shared Connection Key used by "connect" and "status".
# Prefer SRP_SECRET for unattended use and protect files containing a real key.
secret: ""

listen:
  lifetime: 4h
  routes:
    - protocol: tcp
      bind: 127.0.0.1:9443
      target: 10.100.10.10:443
    - protocol: tcp
      bind: 127.0.0.1:9444
      target: 10.100.10.11:443
`

func WriteSample(path string, force bool) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("output path is required")
	}
	if !force {
		if _, err := os.Stat(path); err == nil {
			return fmt.Errorf("%s already exists; use --force to overwrite it", path)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("inspect %q: %w", path, err)
		}
	}
	if dir := filepath.Dir(path); dir != "." {
		if _, err := os.Stat(dir); err != nil {
			return fmt.Errorf("output directory %q is not available: %w", dir, err)
		}
	}
	if err := os.WriteFile(path, []byte(Sample), 0o600); err != nil {
		return fmt.Errorf("write sample config %q: %w", path, err)
	}
	return nil
}
