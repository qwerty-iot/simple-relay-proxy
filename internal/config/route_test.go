package config

import (
	"strings"
	"testing"
)

func TestParseRoute(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		value   string
		want    Route
		wantErr string
	}{
		{name: "IPv4", value: "tcp,:9443,10.100.10.10:443", want: Route{Protocol: "tcp", Bind: ":9443", Target: "10.100.10.10:443"}},
		{name: "IPv6", value: "TCP,[::1]:9443,[fd00::10]:443", want: Route{Protocol: "tcp", Bind: "[::1]:9443", Target: "[fd00::10]:443"}},
		{name: "UDP reserved", value: "udp,:9443,10.0.0.1:443", wantErr: "only tcp"},
		{name: "missing fields", value: "tcp,:9443", wantErr: "protocol,bind,target"},
		{name: "zero port", value: "tcp,:0,10.0.0.1:443", wantErr: "invalid bind port"},
		{name: "unbracketed IPv6", value: "tcp,::1:9443,[::1]:443", wantErr: "invalid bind address"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseRoute(test.value)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("ParseRoute() error = %v, want substring %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseRoute() error = %v", err)
			}
			if got != test.want {
				t.Fatalf("ParseRoute() = %#v, want %#v", got, test.want)
			}
		})
	}
}

func TestValidateRoutesRejectsDuplicateBind(t *testing.T) {
	t.Parallel()
	err := ValidateRoutes([]Route{
		{Protocol: "tcp", Bind: ":9443", Target: "10.0.0.1:443"},
		{Protocol: "tcp", Bind: ":9443", Target: "10.0.0.2:443"},
	})
	if err == nil || !strings.Contains(err.Error(), "duplicate bind") {
		t.Fatalf("ValidateRoutes() error = %v, want duplicate bind", err)
	}
}
