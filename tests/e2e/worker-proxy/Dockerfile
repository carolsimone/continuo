FROM golang:1.25.12-alpine AS build
WORKDIR /src
COPY main.go .
RUN go mod init worker-proxy && CGO_ENABLED=0 go build -o /out/worker-proxy .

FROM alpine:3.20
COPY --from=build /out/worker-proxy /usr/local/bin/worker-proxy
EXPOSE 3128 3129 3130
USER 65534:65534
ENTRYPOINT ["worker-proxy"]
