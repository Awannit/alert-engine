# Build a static binary, then run it on a minimal image that has CA
# certificates and time zone data.
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /alert-engine .

FROM gcr.io/distroless/static-debian12
COPY --from=build /alert-engine /alert-engine
ENV DB_PATH=/data/alerts.db
CMD ["/alert-engine", "serve"]
