package config

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

type Route struct {
	Protocol string `yaml:"protocol"`
	Bind     string `yaml:"bind"`
	Target   string `yaml:"target"`
}

func ParseRoute(spec string) (Route, error) {
	parts := strings.SplitN(spec, ",", 3)
	if len(parts) != 3 {
		return Route{}, fmt.Errorf("route must be protocol,bind,target")
	}
	route := Route{
		Protocol: strings.ToLower(strings.TrimSpace(parts[0])),
		Bind:     strings.TrimSpace(parts[1]),
		Target:   strings.TrimSpace(parts[2]),
	}
	if err := ValidateRoute(route); err != nil {
		return Route{}, err
	}
	return route, nil
}

func ValidateRoutes(routes []Route) error {
	if len(routes) == 0 {
		return fmt.Errorf("at least one route is required")
	}
	seen := make(map[string]struct{}, len(routes))
	for i, route := range routes {
		if err := ValidateRoute(route); err != nil {
			return fmt.Errorf("route %d: %w", i+1, err)
		}
		key := strings.ToLower(route.Protocol) + "\x00" + route.Bind
		if _, ok := seen[key]; ok {
			return fmt.Errorf("route %d: duplicate bind address %q", i+1, route.Bind)
		}
		seen[key] = struct{}{}
	}
	return nil
}

func ValidateRoute(route Route) error {
	if strings.ToLower(strings.TrimSpace(route.Protocol)) != "tcp" {
		return fmt.Errorf("unsupported protocol %q; only tcp is available", route.Protocol)
	}
	if err := validateEndpoint("bind", route.Bind); err != nil {
		return err
	}
	if err := validateEndpoint("target", route.Target); err != nil {
		return err
	}
	return nil
}

func validateEndpoint(name, address string) error {
	if strings.TrimSpace(address) != address || address == "" {
		return fmt.Errorf("%s address is empty or contains surrounding whitespace", name)
	}
	_, portText, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("invalid %s address %q: %w", name, address, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("invalid %s port %q", name, portText)
	}
	return nil
}

func (r Route) String() string {
	return fmt.Sprintf("%s,%s,%s", r.Protocol, r.Bind, r.Target)
}
