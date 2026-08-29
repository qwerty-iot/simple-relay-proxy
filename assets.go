// Package srpassets exposes the web artwork embedded in srp-server.
package srpassets

import _ "embed"

var (
	//go:embed srp-logo-light.png
	LogoLightPNG []byte

	//go:embed srp-logo-dark.png
	LogoDarkPNG []byte
)
