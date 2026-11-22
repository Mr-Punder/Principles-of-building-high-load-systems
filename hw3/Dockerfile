FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /producer ./cmd/producer

FROM alpine:3.22
RUN adduser -D lab
COPY --from=build /producer /usr/local/bin/producer
USER lab
ENTRYPOINT ["producer"]
