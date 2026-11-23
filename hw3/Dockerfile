FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /producer ./cmd/producer && \
    CGO_ENABLED=0 go build -trimpath -o /consumer ./cmd/consumer

FROM alpine:3.22
RUN adduser -D lab
COPY --from=build /producer /usr/local/bin/producer
COPY --from=build /consumer /usr/local/bin/consumer
USER lab
ENTRYPOINT ["producer"]
