FROM golang:1.25.0 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /http-server ./cmd/http-server

FROM alpine:3.22
COPY --from=build /http-server /usr/local/bin/http-server
USER nobody
ENTRYPOINT ["/usr/local/bin/http-server"]
