# Build a static binary on the target arch, run it on scratch: ~8 MB image.
FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY main.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /kilo-relay-go .

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /kilo-relay-go /kilo-relay-go
COPY config.example.json /config.json
ENV KILO_RELAY_CONFIG=/config.json
EXPOSE 8080
# The upstream is TLS and the box has no DNS cache worth seeding; scratch has no
# /etc/passwd, so run as nobody by uid.
USER 65534:65534
ENTRYPOINT ["/kilo-relay-go"]
