FROM golang:1.27.1-alpine AS build
WORKDIR /src
COPY api ./api
COPY routing ./routing
WORKDIR /src/routing
RUN CGO_ENABLED=0 go build -mod=readonly -trimpath -o /router ./cmd/router

FROM alpine:3.23
COPY --from=build /router /usr/local/bin/router
USER 10001
ENTRYPOINT ["router"]
