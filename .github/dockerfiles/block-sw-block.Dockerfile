FROM golang:1.25-bookworm AS build

WORKDIR /src/seaweed-block
COPY seaweed-block/go.mod seaweed-block/go.sum ./
RUN go mod download
COPY . /src
RUN CGO_ENABLED=0 go build -o /out/blockmaster ./cmd/blockmaster && \
    CGO_ENABLED=0 go build -o /out/blockvolume ./cmd/blockvolume && \
    CGO_ENABLED=0 go build -o /out/sw-block ./cmd/sw-block
# No lab build reaches an image (scripts/refuse-lab-binary.sh): refuse it before the
# runtime stage, so neither a build nor a push of this image can complete.
RUN bash scripts/refuse-lab-binary.sh /out/blockmaster /out/blockvolume /out/sw-block

FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends kmod && \
    rm -rf /var/lib/apt/lists/*

COPY --from=build /out/blockmaster /usr/local/bin/blockmaster
COPY --from=build /out/blockvolume /usr/local/bin/blockvolume
COPY --from=build /out/sw-block /usr/local/bin/sw-block

USER 65532:65532
