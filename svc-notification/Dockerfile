FROM golang:1.22-alpine AS build
WORKDIR /app
COPY go.mod .
RUN go mod download
COPY . .
RUN go build -o svc-notification

FROM alpine:3.20
WORKDIR /app
COPY --from=build /app/svc-notification /usr/local/bin/svc-notification
ENTRYPOINT ["/usr/local/bin/svc-notification"]