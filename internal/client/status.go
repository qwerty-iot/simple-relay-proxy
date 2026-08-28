package client

import (
	"context"
	"errors"
	"fmt"
	"time"

	srpv1 "github.com/qwerty-iot/simple-relay-proxy/api/srp/v1"
)

func GetStatus(ctx context.Context, server, secret string, transport TransportConfig) (*srpv1.StatusResponse, error) {
	if secret == "" {
		return nil, errors.New("connection key is required")
	}
	connection, err := Dial(server, transport)
	if err != nil {
		return nil, err
	}
	defer connection.Close()
	requestContext, cancel := context.WithTimeout(authContext(ctx, secret), 15*time.Second)
	defer cancel()
	response, err := srpv1.NewRelayClient(connection).Status(requestContext, &srpv1.StatusRequest{})
	if err != nil {
		return nil, fmt.Errorf("query session status: %w", err)
	}
	return response, nil
}
