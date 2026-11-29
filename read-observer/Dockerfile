FROM golang:1.27.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /read-observer ./cmd/read-observer

FROM scratch
COPY --from=build /read-observer /read-observer
COPY LICENSE /usr/share/licenses/read-observer/LICENSE
USER 10001:10001
ENTRYPOINT ["/read-observer"]
