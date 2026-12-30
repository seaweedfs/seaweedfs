# Node-agent image for the SeaweedFS kernel VFS DaemonSet.
# Build with the repository as context (the filer's proto is in weed/pb):
#   docker build -f seaweed-vfs/packaging/k8s/Dockerfile -t ghcr.io/seaweedfs/seaweedfs-vfs:0.1.2 .
#
# It ships the sw-kd daemon + module/mount tooling. The kernel module itself is
# loaded from the host's /lib/modules (mounted into the pod); for a pinned-kernel
# cluster you may instead bake a matching seaweedvfs.ko into /opt/seaweedvfs/.

FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
        protobuf-compiler pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src/seaweed-vfs
COPY weed/pb/filer.proto /src/weed/pb/
COPY seaweed-vfs .
RUN cargo build --release --locked -p sw-kd

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        kmod util-linux psmisc ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/seaweed-vfs/target/release/sw-kd /usr/sbin/sw-kd
COPY seaweed-vfs/packaging/k8s/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh
# Optionally bake a precompiled module for a pinned-kernel / immutable cluster.
# packaging/k8s/baked/ is empty by default (only .keep), so /opt/seaweedvfs holds
# no .ko and entrypoint.sh falls back to the host's /lib/modules. The release CI
# can drop a vermagic-matching seaweedvfs.ko in here to build a `:<tag>-k<kver>`
# image variant for clusters whose nodes can't load from /lib/modules (no DKMS /
# no kmod package on the node, e.g. non-SecureBoot Talos or Flatcar).
COPY seaweed-vfs/packaging/k8s/baked/ /opt/seaweedvfs/
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
