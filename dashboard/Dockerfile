FROM golang:1.27.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/dashboard ./cmd/dashboard
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /dashboard ./cmd/dashboard

FROM oven/bun:1.4.4 AS web
WORKDIR /web
COPY dashboard/web/package.json dashboard/web/bun.lock ./
RUN bun install --frozen-lockfile
COPY dashboard/web/ ./
RUN bun run build

FROM alpine:3.24.4
RUN apk add --no-cache ca-certificates
COPY --from=build /dashboard /usr/local/bin/dashboard
COPY --from=web /web/dist /app/web
COPY LICENSE /usr/share/licenses/dashboard/LICENSE
USER 10001:10001
ENTRYPOINT ["dashboard"]
CMD ["--assets=/app/web"]
