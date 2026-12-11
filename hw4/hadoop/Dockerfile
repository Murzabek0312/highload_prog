FROM golang:1.26.0-alpine AS build
WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -o /events .

FROM ghcr.io/apache/hadoop:3.5.0
COPY --from=build /events /opt/hw4/events
COPY init.sh job.sh /opt/hw4/
