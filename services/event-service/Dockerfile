FROM golang:1.27.5-bookworm AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY gen ./gen
COPY services/event-service ./services/event-service

RUN CGO_ENABLED=0 go build -o /out/event-service ./services/event-service

FROM alpine:3.21

COPY --from=build /out/event-service /usr/local/bin/event-service

EXPOSE 50052 8082

ENTRYPOINT ["/usr/local/bin/event-service"]
