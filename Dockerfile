FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /gateway ./cmd/gateway

FROM alpine:3.23
RUN apk add --no-cache ca-certificates && addgroup -g 10001 gateway && adduser -D -u 10001 -G gateway gateway
WORKDIR /app
RUN mkdir /app/data && chown gateway:gateway /app/data
COPY --from=build /gateway /usr/local/bin/gateway
USER gateway
EXPOSE 8080
ENTRYPOINT ["gateway"]
CMD ["serve", "-config", "/app/config.yaml"]
