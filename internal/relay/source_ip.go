package relay

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"time"

	proxyproto "github.com/pires/go-proxyproto"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

type ClientIPMode string

const (
	ClientIPModeDirect    ClientIPMode = "direct"
	ClientIPModeForwarded ClientIPMode = "forwarded"
	ClientIPModeProxyV2   ClientIPMode = "proxy-v2"
)

var ErrClientIPAttribution = errors.New("client IP attribution failed")

type SourceAttributor struct {
	mode    ClientIPMode
	trusted []netip.Prefix
}

func NewSourceAttributor(mode string, trustedProxyCIDRs []string) (*SourceAttributor, error) {
	parsedMode := ClientIPMode(strings.ToLower(strings.TrimSpace(mode)))
	switch parsedMode {
	case ClientIPModeDirect, ClientIPModeForwarded, ClientIPModeProxyV2:
	default:
		return nil, fmt.Errorf("invalid client IP mode %q", mode)
	}
	if parsedMode != ClientIPModeDirect && len(trustedProxyCIDRs) == 0 {
		return nil, fmt.Errorf("at least one trusted proxy CIDR is required for client IP mode %s", parsedMode)
	}

	trusted := make([]netip.Prefix, 0, len(trustedProxyCIDRs))
	for _, value := range trustedProxyCIDRs {
		prefix, err := parseCanonicalPrefix(value)
		if err != nil {
			return nil, fmt.Errorf("invalid trusted proxy CIDR %q: %w", value, err)
		}
		trusted = append(trusted, prefix)
	}
	return &SourceAttributor{mode: parsedMode, trusted: trusted}, nil
}

func (a *SourceAttributor) Mode() ClientIPMode {
	if a == nil {
		return ClientIPModeDirect
	}
	return a.mode
}

func (a *SourceAttributor) Resolve(ctx context.Context) (string, error) {
	immediate, err := peerAddress(ctx)
	if err != nil {
		return "", fmt.Errorf("%w: peer address is unavailable", ErrClientIPAttribution)
	}
	if a == nil || a.mode != ClientIPModeForwarded || !a.isTrusted(immediate) {
		return immediate.String(), nil
	}

	values := metadata.ValueFromIncomingContext(ctx, "x-forwarded-for")
	if len(values) == 0 {
		return "", fmt.Errorf("%w: trusted proxy omitted forwarding metadata", ErrClientIPAttribution)
	}
	chain := make([]netip.Addr, 0, len(values)+1)
	for _, value := range values {
		for _, item := range strings.Split(value, ",") {
			address, parseErr := netip.ParseAddr(strings.TrimSpace(item))
			if parseErr != nil || address.Zone() != "" {
				return "", fmt.Errorf("%w: forwarding metadata is malformed", ErrClientIPAttribution)
			}
			chain = append(chain, address.Unmap())
		}
	}
	if len(chain) == 0 {
		return "", fmt.Errorf("%w: forwarding metadata is empty", ErrClientIPAttribution)
	}
	for index := len(chain) - 1; index >= 0; index-- {
		if !a.isTrusted(chain[index]) {
			return chain[index].String(), nil
		}
	}
	return "", fmt.Errorf("%w: forwarding chain contains no client address", ErrClientIPAttribution)
}

func (a *SourceAttributor) WrapListener(listener net.Listener) (net.Listener, error) {
	if listener == nil {
		return nil, errors.New("listener is required")
	}
	if a == nil || a.mode != ClientIPModeProxyV2 {
		return listener, nil
	}
	ranges := make([]string, 0, len(a.trusted))
	for _, prefix := range a.trusted {
		ranges = append(ranges, prefix.String())
	}
	policy, err := proxyproto.TrustProxyHeaderFromRanges(ranges)
	if err != nil {
		return nil, fmt.Errorf("configure trusted PROXY senders: %w", err)
	}
	return &proxyproto.Listener{
		Listener:          listener,
		ConnPolicy:        policy,
		ReadHeaderTimeout: 5 * time.Second,
		ValidateHeader: func(header *proxyproto.Header) error {
			if header == nil || header.Version != 2 || !header.Command.IsProxy() {
				return errors.New("a TCP PROXY protocol v2 header is required")
			}
			if header.TransportProtocol != proxyproto.TCPv4 && header.TransportProtocol != proxyproto.TCPv6 {
				return errors.New("PROXY protocol v2 header must describe TCP")
			}
			if header.SourceAddr == nil || header.DestinationAddr == nil {
				return errors.New("PROXY protocol v2 header is missing addresses")
			}
			return nil
		},
	}, nil
}

func (a *SourceAttributor) isTrusted(address netip.Addr) bool {
	address = address.Unmap()
	for _, prefix := range a.trusted {
		if prefix.Contains(address) {
			return true
		}
	}
	return false
}

func parseCanonicalPrefix(value string) (netip.Prefix, error) {
	prefix, err := netip.ParsePrefix(strings.TrimSpace(value))
	if err != nil {
		return netip.Prefix{}, err
	}
	address := prefix.Addr()
	bits := prefix.Bits()
	if address.Is4In6() {
		address = address.Unmap()
		bits -= 96
		if bits < 0 {
			return netip.Prefix{}, errors.New("IPv4-mapped prefix is broader than IPv4")
		}
	}
	return netip.PrefixFrom(address.Unmap(), bits).Masked(), nil
}

func peerAddress(ctx context.Context) (netip.Addr, error) {
	peerInfo, ok := peer.FromContext(ctx)
	if !ok || peerInfo.Addr == nil {
		return netip.Addr{}, errors.New("peer address is unavailable")
	}
	switch address := peerInfo.Addr.(type) {
	case *net.TCPAddr:
		parsed, ok := netip.AddrFromSlice(address.IP)
		if !ok {
			return netip.Addr{}, errors.New("peer IP is invalid")
		}
		return parsed.Unmap(), nil
	default:
		host, _, err := net.SplitHostPort(address.String())
		if err != nil {
			host = address.String()
		}
		parsed, err := netip.ParseAddr(host)
		if err != nil {
			return netip.Addr{}, errors.New("peer IP is invalid")
		}
		return parsed.Unmap(), nil
	}
}
