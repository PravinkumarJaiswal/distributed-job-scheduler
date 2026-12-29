FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -o /out/scheduler ./cmd/scheduler

FROM alpine:3.20
RUN adduser -D -H appuser
WORKDIR /app
COPY --from=build /out/scheduler ./scheduler
USER appuser
EXPOSE 8080
ENTRYPOINT ["./scheduler"]
