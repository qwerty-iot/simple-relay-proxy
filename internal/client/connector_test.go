package client

import (
	"net"
	"testing"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
)

func TestBindRoutesIsAtomic(t *testing.T) {
	t.Parallel()
	firstAddress := unusedTCPAddress(t)
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	routes := []*srpv1.Route{
		{Id: "route-1", Protocol: srpv1.Protocol_PROTOCOL_TCP, BindAddress: firstAddress, TargetAddress: "127.0.0.1:443"},
		{Id: "route-2", Protocol: srpv1.Protocol_PROTOCOL_TCP, BindAddress: occupied.Addr().String(), TargetAddress: "127.0.0.1:443"},
	}
	if bindings, err := bindRoutes(routes); err == nil {
		closeBindings(bindings)
		t.Fatal("bindRoutes() unexpectedly succeeded")
	}
	probe, err := net.Listen("tcp", firstAddress)
	if err != nil {
		t.Fatalf("first route remained bound after atomic bind failure: %v", err)
	}
	_ = probe.Close()
}

func TestEnrollmentKeyIsRequiredWhenConfigured(t *testing.T) {
	t.Parallel()
	address, _, stopRelay := startPlaintextRelay(t, "required-enrollment")
	defer stopRelay()
	connection, err := Dial(address, TransportConfig{Plaintext: true})
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	api := srpv1.NewRelayClient(connection)
	request := &srpv1.CreateSessionRequest{
		LifetimeSeconds: 60,
		Routes: []*srpv1.Route{{
			Protocol:      srpv1.Protocol_PROTOCOL_TCP,
			BindAddress:   "127.0.0.1:9443",
			TargetAddress: "127.0.0.1:443",
		}},
	}
	if _, err := api.CreateSession(enrollmentContext(t.Context(), "wrong"), request); err == nil {
		t.Fatal("CreateSession(wrong enrollment key) unexpectedly succeeded")
	}
	response, err := api.CreateSession(enrollmentContext(t.Context(), "required-enrollment"), request)
	if err != nil {
		t.Fatalf("CreateSession(correct enrollment key) error = %v", err)
	}
	if response.GetConnectionKey() == "" {
		t.Fatal("CreateSession() returned an empty Connection Key")
	}
}
