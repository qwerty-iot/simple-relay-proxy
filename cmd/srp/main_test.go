package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	clientconfig "github.com/qwerty-iot/simple-relay-proxy/internal/config"
)

func TestFindConfigPath(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		args    []string
		want    string
		wantErr bool
	}{
		{args: []string{"--server", "example.com"}},
		{args: []string{"--config", "custom.yaml"}, want: "custom.yaml"},
		{args: []string{"--config=custom.yaml"}, want: "custom.yaml"},
		{args: []string{"--config"}, wantErr: true},
	} {
		path, err := findConfigPath(test.args)
		if test.wantErr {
			if err == nil {
				t.Fatalf("findConfigPath(%v) unexpectedly succeeded", test.args)
			}
			continue
		}
		if err != nil || path != test.want {
			t.Fatalf("findConfigPath(%v) = %q, %v; want %q", test.args, path, err, test.want)
		}
	}
}

func TestCommonDefaultsEnvironmentOverridesYAML(t *testing.T) {
	t.Setenv("SRP_SERVER", "environment.example:7443")
	t.Setenv("SRP_CA_FILE", "environment-ca.pem")
	t.Setenv("SRP_PLAINTEXT", "true")
	options, err := commonDefaults(clientconfig.File{
		Server: "yaml.example",
		TLS:    clientconfig.TLS{CAFile: "yaml-ca.pem"},
	}, "config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if options.server != "environment.example:7443" || options.caFile != "environment-ca.pem" || !options.plaintext {
		t.Fatalf("commonDefaults() = %#v", options)
	}
}

func TestRouteFlagsReplaceConfigRoutes(t *testing.T) {
	t.Parallel()
	routes := []clientconfig.Route{{Protocol: "tcp", Bind: ":9000", Target: "10.0.0.1:443"}}
	values := routeFlags{routes: &routes}
	if err := values.Set("tcp,:9443,10.0.0.2:443"); err != nil {
		t.Fatal(err)
	}
	if err := values.Set("tcp,:9444,10.0.0.3:443"); err != nil {
		t.Fatal(err)
	}
	if len(routes) != 2 || routes[0].Bind != ":9443" || routes[1].Bind != ":9444" {
		t.Fatalf("route overrides = %#v", routes)
	}
}

func TestSampleConfigCommandRefusesOverwrite(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "config.yaml")
	var stdout, stderr bytes.Buffer
	if err := run(context.Background(), []string{"sample-config", "--output", path}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "Wrote") {
		t.Fatalf("stdout = %q", stdout.String())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "server: srp.qwerty-iot.com") {
		t.Fatalf("sample config = %q", data)
	}
	if err := run(context.Background(), []string{"sample-config", "--output", path}, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("second sample-config error = %v", err)
	}
	if err := run(context.Background(), []string{"sample-config", "--output", path, "--force"}, &stdout, &stderr); err != nil {
		t.Fatalf("forced sample-config error = %v", err)
	}
}

func TestVersionAndHelp(t *testing.T) {
	t.Parallel()
	var output bytes.Buffer
	if err := run(context.Background(), []string{"version"}, &output, &output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "srp dev") {
		t.Fatalf("version output = %q", output.String())
	}
	output.Reset()
	if err := run(context.Background(), []string{"help"}, &output, &output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "srp listen") {
		t.Fatalf("help output = %q", output.String())
	}
}
