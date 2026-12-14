FROM golang:1.25-bookworm AS build

WORKDIR /src/seaweed-block
COPY seaweed-block/go.mod seaweed-block/go.sum ./
RUN go mod download
COPY . /src
RUN CGO_ENABLED=0 go build -o /out/blockcsi ./cmd/blockcsi
# No lab build reaches an image (scripts/refuse-lab-binary.sh): refuse it before the
# runtime stage, so neither a build nor a push of this image can complete.
RUN bash scripts/refuse-lab-binary.sh /out/blockcsi

FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      e2fsprogs \
      kmod \
      multipath-tools \
      nvme-cli \
      open-iscsi \
      sg3-utils \
      util-linux && \
    rm -rf /var/lib/apt/lists/*

COPY --from=build /out/blockcsi /usr/local/bin/blockcsi

ENTRYPOINT ["/usr/local/bin/blockcsi"]
