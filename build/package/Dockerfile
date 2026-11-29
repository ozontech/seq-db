ARG GO_VERSION
ARG APP_IMAGE=ubuntu:latest

# Build
FROM golang:${GO_VERSION:-1.27} AS build

WORKDIR /seq-db

COPY go.mod go.sum ./

RUN go mod download

COPY . .

ARG VERSION
ARG BUILD_TIME

ARG CGO_ENABLED=1
ARG GOEXPERIMENT

RUN CGO_ENABLED=${CGO_ENABLED} GOEXPERIMENT=${GOEXPERIMENT} go build -trimpath \
    -tags 'netgo osusergo' \
    -ldflags "-w -s  \
    -X github.com/ozontech/seq-db/buildinfo.Version=${VERSION}  \
    -X github.com/ozontech/seq-db/buildinfo.BuildTime=${BUILD_TIME}" \
    -o seq-db ./cmd/seq-db

RUN CGO_ENABLED=${CGO_ENABLED} GOEXPERIMENT=${GOEXPERIMENT} go build -trimpath \
    -tags 'netgo osusergo' \
    -ldflags "-w -s" \
    -o fraction ./cmd/fraction

RUN CGO_ENABLED=${CGO_ENABLED} GOEXPERIMENT=${GOEXPERIMENT} go build -trimpath \
    -tags 'netgo osusergo' \
    -ldflags "-w -s" \
    -o replay ./cmd/replay

# Deploy
FROM $APP_IMAGE

WORKDIR /seq-db

COPY --from=build /seq-db/seq-db /seq-db/seq-db
COPY --from=build /seq-db/fraction /seq-db/fraction
COPY --from=build /seq-db/replay /seq-db/replay
COPY --from=build /seq-db/utils/with-config.sh /seq-db/with-config.sh

ENTRYPOINT [ "./seq-db" ]
