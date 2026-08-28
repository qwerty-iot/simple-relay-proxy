# syntax=docker/dockerfile:1.7

ARG GO_VERSION=1.25
FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-alpine AS build

ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_TIME=unknown

WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -buildvcs=false \
      -ldflags="-s -w -X github.com/qwerty-iot/simple-relay-proxy/internal/version.Version=$VERSION -X github.com/qwerty-iot/simple-relay-proxy/internal/version.Commit=$COMMIT -X github.com/qwerty-iot/simple-relay-proxy/internal/version.BuildTime=$BUILD_TIME" \
      -o /out/srp-server ./cmd/srp-server

FROM scratch
COPY --from=build /out/srp-server /srp-server
USER 65532:65532
EXPOSE 7443 8080
STOPSIGNAL SIGTERM
ENTRYPOINT ["/srp-server"]
