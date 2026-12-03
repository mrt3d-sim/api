FROM golang:1.27.4-alpine3.23 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/api ./cmd/api

FROM alpine:3.23.3
RUN adduser -D -H -u 10001 api
COPY --from=build /out/api /api
USER api
EXPOSE 8080
ENTRYPOINT ["/api"]
