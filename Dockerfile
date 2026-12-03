FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/
COPY migrations/ migrations/
ARG GATEWAY_BUILD_VERSION
RUN source_hash="$(find cmd internal migrations go.mod go.sum -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum | cut -d' ' -f1)" && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-X main.buildVersion=${GATEWAY_BUILD_VERSION:-source-$source_hash}" -o /gateway ./cmd/gateway

FROM alpine:3.23
RUN apk add --no-cache ca-certificates && addgroup -g 10001 gateway && adduser -D -u 10001 -G gateway gateway
WORKDIR /app
RUN mkdir -m 0700 /app/data && chown gateway:gateway /app/data
COPY --from=build /gateway /usr/local/bin/gateway
USER gateway
EXPOSE 8080
ENTRYPOINT ["gateway"]
CMD ["serve", "-config", "/app/config.yaml"]
