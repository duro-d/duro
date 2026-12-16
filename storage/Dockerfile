FROM golang:1.25-alpine AS build
WORKDIR /src
COPY api ./api
COPY storage ./storage
WORKDIR /src/storage
RUN CGO_ENABLED=0 go build -mod=readonly -trimpath -o /storage ./cmd/storage

FROM alpine:3.23
RUN adduser -D -u 10001 storage
COPY --from=build /storage /usr/local/bin/storage
USER storage
ENTRYPOINT ["/usr/local/bin/storage"]
