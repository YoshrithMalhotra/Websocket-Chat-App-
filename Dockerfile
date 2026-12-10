# Build a static binary (the SQLite driver is pure Go, so no cgo).
FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/streamforge ./cmd/streamforge

FROM alpine:3.20
RUN adduser -D -u 10001 streamforge && mkdir /data && chown streamforge /data
COPY --from=build /out/streamforge /usr/local/bin/streamforge
USER streamforge
ENV STREAMFORGE_DB=/data/streamforge.db PORT=8080
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s CMD wget -qO- http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["streamforge"]
CMD ["serve"]
