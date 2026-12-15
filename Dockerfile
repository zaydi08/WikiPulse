# One image, several binaries: compose picks which one to run.
# Stage 1 compiles with the full Go toolchain; stage 2 ships only the binaries
# on a tiny distroless base (no shell, runs as non-root): ~15 MB, small attack surface.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ingester ./cmd/ingester && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/processor ./cmd/processor

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
WORKDIR /data
USER nonroot
ENTRYPOINT ["/usr/local/bin/ingester"]
