FROM golang:1.27.5-bookworm AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY gen ./gen
COPY services/volunteer-service ./services/volunteer-service

RUN CGO_ENABLED=0 go build -o /out/volunteer-service ./services/volunteer-service

FROM alpine:3.21

COPY --from=build /out/volunteer-service /usr/local/bin/volunteer-service

EXPOSE 50051 8081

ENTRYPOINT ["/usr/local/bin/volunteer-service"]
