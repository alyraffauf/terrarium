FROM golang:1.27.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /terrarium ./cmd/terrarium

FROM alpine:3.24.4
RUN apk add --no-cache ca-certificates && adduser -D -u 10001 terrarium && mkdir /data && chown terrarium /data
COPY --from=build /terrarium /usr/local/bin/terrarium
COPY LICENSE /usr/share/licenses/terrarium/LICENSE
USER terrarium
WORKDIR /data
VOLUME ["/data"]
ENTRYPOINT ["terrarium"]
