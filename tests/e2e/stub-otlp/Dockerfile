FROM golang:1.25.12-alpine AS build
WORKDIR /src
COPY main.go .
RUN go mod init stub-otlp && CGO_ENABLED=0 go build -o /out/stub-otlp .

FROM alpine:3.20
COPY --from=build /out/stub-otlp /usr/local/bin/stub-otlp
EXPOSE 9300
USER 65534:65534
ENTRYPOINT ["stub-otlp"]
