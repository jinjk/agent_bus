FROM golang:1.24.10-bookworm AS build
WORKDIR /src/registry
COPY registry/go.mod registry/go.sum ./
RUN go mod download
COPY registry/ ./
RUN CGO_ENABLED=0 go build -o /out/registryd ./cmd/registryd && CGO_ENABLED=0 go build -o /out/busctl ./cmd/busctl && CGO_ENABLED=0 go build -o /out/healthcheck ./cmd/healthcheck
FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/ /app/
COPY deploy/nats/streams.json /app/deploy/nats/streams.json
USER nonroot:nonroot
ENTRYPOINT ["/app/registryd"]
