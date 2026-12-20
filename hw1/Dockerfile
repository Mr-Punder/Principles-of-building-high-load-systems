FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /bin/hw1/ ./cmd/...

FROM alpine:3.22
COPY --from=build /bin/hw1/ /usr/local/bin/
USER 10001:10001
CMD ["api"]
