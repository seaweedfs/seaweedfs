#!/bin/bash
#
# SeaweedFS Installer
# Downloads Go and/or Rust binaries from GitHub releases.
#
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/seaweedfs/seaweedfs/master/install.sh | bash
#   curl -fsSL ... | bash -s -- --component volume-rust --large-disk
#   curl -fsSL ... | bash -s -- --version 4.34 --dir /usr/local/bin
#   curl -fsSL ... | bash -s -- --enterprise --component all
#
# Options:
#   --component COMP   Which binary to install: weed, volume-rust, worker-rust, vector, all (default: weed)
#   --version VER      Release version tag (default: latest)
#   --large-disk       Use large disk variant (5-byte offset, 8TB max volume)
#   --dir DIR          Installation directory (default: /usr/local/bin)
#   --enterprise       Install SeaweedFS Enterprise binaries (from seaweedfs/artifactory)
#   --help             Show this help message

set -euo pipefail

REPO="seaweedfs/seaweedfs"
COMPONENT="weed"
VERSION=""
LARGE_DISK=false
INSTALL_DIR="/usr/local/bin"
WORKER_INSTALLED=false
VECTOR_INSTALLED=false
VOLUME_INSTALLED=false
ENTERPRISE=false
# Enterprise assets carry this after the binary name, e.g. weed-vector-enterprise_linux_amd64.tar.gz.
EDITION=""

# Colors (if terminal supports them)
if [ -t 1 ]; then
    RED='\033[0;31m'
    GREEN='\033[0;32m'
    YELLOW='\033[0;33m'
    BLUE='\033[0;34m'
    NC='\033[0m'
else
    RED='' GREEN='' YELLOW='' BLUE='' NC=''
fi

info()  { echo -e "${BLUE}[info]${NC} $*"; }
ok()    { echo -e "${GREEN}[ok]${NC} $*"; }
warn()  { echo -e "${YELLOW}[warn]${NC} $*"; }
error() { echo -e "${RED}[error]${NC} $*" >&2; exit 1; }

usage() {
    sed -n '/^# Usage:/,/^$/p' "$0" | sed 's/^# \?//'
    exit 0
}

# Parse arguments
while [ $# -gt 0 ]; do
    case "$1" in
        --component)  COMPONENT="$2"; shift 2 ;;
        --version)    VERSION="$2"; shift 2 ;;
        --large-disk) LARGE_DISK=true; shift ;;
        --dir)        INSTALL_DIR="$2"; shift 2 ;;
        --enterprise) ENTERPRISE=true; REPO="seaweedfs/artifactory"; EDITION="-enterprise"; shift ;;
        --help|-h)    usage ;;
        *)            error "Unknown option: $1. Use --help for usage." ;;
    esac
done

# Detect OS and architecture
detect_platform() {
    local os arch

    case "$(uname -s)" in
        Linux*)   os="linux" ;;
        Darwin*)  os="darwin" ;;
        MINGW*|MSYS*|CYGWIN*) os="windows" ;;
        FreeBSD*) os="freebsd" ;;
        *)        error "Unsupported OS: $(uname -s)" ;;
    esac

    case "$(uname -m)" in
        x86_64|amd64)   arch="amd64" ;;
        aarch64|arm64)  arch="arm64" ;;
        armv7l|armv6l)  arch="arm" ;;
        *)              error "Unsupported architecture: $(uname -m)" ;;
    esac

    echo "${os}" "${arch}"
}

# Get latest release tag from GitHub API
# The Enterprise repo also releases other products (vfs-*, previews), which can
# be its latest release, so take the newest plain version tag like 4.53.
get_latest_version() {
    local url="https://api.github.com/repos/${REPO}/releases/latest"
    if [ "$ENTERPRISE" = true ]; then
        url="https://api.github.com/repos/${REPO}/releases?per_page=30"
    fi
    local body
    if command -v curl &>/dev/null; then
        body="$(curl -fsSL "$url")"
    elif command -v wget &>/dev/null; then
        body="$(wget -qO- "$url")"
    else
        error "Neither curl nor wget found. Please install one."
    fi
    echo "$body" | grep '"tag_name"' | sed 's/.*"tag_name": *"\([^"]*\)".*/\1/' | grep -E '^[0-9]+(\.[0-9]+)+$' | head -1 || true
}

# Download a file
download() {
    local url="$1" dest="$2"
    info "Downloading ${url}"
    if command -v curl &>/dev/null; then
        curl -fsSL -o "$dest" "$url"
    elif command -v wget &>/dev/null; then
        wget -qO "$dest" "$url"
    fi
}

# Build Go weed binary asset name
go_asset_name() {
    local os="$1" arch="$2"
    local suffix="${os}_${arch}"
    if [ "$LARGE_DISK" = true ]; then
        suffix="${suffix}_large_disk"
    fi
    if [ "$ENTERPRISE" = true ]; then
        suffix="weed-enterprise-${suffix}"
    fi
    if [ "$os" = "windows" ]; then
        echo "${suffix}.zip"
    else
        echo "${suffix}.tar.gz"
    fi
}

# Build Rust volume server asset name
rust_asset_name() {
    local os="$1" arch="$2"
    local prefix="weed-volume${EDITION}"
    if [ "$LARGE_DISK" = true ]; then
        prefix="${prefix}_large_disk"
    fi
    local suffix="${os}_${arch}"
    if [ "$os" = "windows" ]; then
        echo "${prefix}_${suffix}.zip"
    else
        echo "${prefix}_${suffix}.tar.gz"
    fi
}

# Enterprise publishes the Rust volume server for linux only.
rust_volume_platform_supported() {
    case "$2" in
        amd64|arm64) ;;
        *) return 1 ;;
    esac
    case "$1" in
        linux) return 0 ;;
        darwin|windows) [ "$ENTERPRISE" != true ] ;;
        *) return 1 ;;
    esac
}

# Does a release carry this asset? Answers 0 for yes and 1 for a 404, and stops
# the installer on anything else: a rate limit or a network blip must not read
# as "this release predates the binary" and quietly skip it.
asset_exists() {
    local url="$1" code=""
    if command -v curl &>/dev/null; then
        code="$(curl -sL -o /dev/null -I -w '%{http_code}' "$url" || true)"
    elif command -v wget &>/dev/null; then
        # --spider's exit status folds 404 in with every other server error, so
        # read the status line itself; -S prints one per redirect hop.
        code="$(wget -S --spider -q -O /dev/null "$url" 2>&1 | awk '/^ *HTTP\// {c=$2} END {print c}')"
    fi

    case "$code" in
        200) return 0 ;;
        404) return 1 ;;
        *)   error "Could not check ${url} (HTTP ${code:-none}). Retry, or install components one at a time." ;;
    esac
}

# Build Rust maintenance worker asset name. No large-disk variant: the worker
# maintains tables through the namespace and never opens a volume file.
worker_asset_name() {
    local os="$1" arch="$2"
    echo "weed-worker${EDITION}_${os}_${arch}.tar.gz"
}

# The vector engine behind the S3 Vectors API, built like the worker.
vector_asset_name() {
    local os="$1" arch="$2"
    if [ "$os" = "windows" ]; then
        echo "weed-vector${EDITION}_${os}_${arch}.zip"
    else
        echo "weed-vector${EDITION}_${os}_${arch}.tar.gz"
    fi
}

vector_platform_supported() {
    case "$1/$2" in
        linux/amd64|linux/arm64) return 0 ;;
        darwin/amd64|darwin/arm64|windows/amd64) [ "$ENTERPRISE" != true ] ;;
        *) return 1 ;;
    esac
}

# Extract a zip archive. Only the Windows assets are zips, and Git for Windows
# does not always ship unzip, so fall back to what Windows has: its bsdtar
# (System32\tar.exe; Git Bash's own tar is GNU tar, which cannot read zips) and
# PowerShell. Python is the last resort.
extract_zip() {
    local archive="$1" dest="$2" tool
    if command -v unzip >/dev/null 2>&1; then
        unzip -q "$archive" -d "$dest"
        return
    fi
    while IFS= read -r tool; do
        case "$("$tool" --version 2>/dev/null)" in
            *bsdtar*) "$tool" -xf "$archive" -C "$dest" && return 0 ;;
        esac
    done < <(type -ap bsdtar tar)
    for tool in powershell pwsh; do
        command -v "$tool" >/dev/null 2>&1 || continue
        local archive_arg="$archive" dest_arg="$dest"
        if command -v cygpath >/dev/null 2>&1; then
            archive_arg="$(cygpath -w "$archive")"
            dest_arg="$(cygpath -w "$dest")"
        fi
        ZIP_ARCHIVE="$archive_arg" ZIP_DEST="$dest_arg" "$tool" -NoProfile -NonInteractive -Command \
            '$ErrorActionPreference = "Stop"; Expand-Archive -LiteralPath $env:ZIP_ARCHIVE -DestinationPath $env:ZIP_DEST -Force' \
            && return 0
    done
    for tool in python3 python; do
        command -v "$tool" >/dev/null 2>&1 || continue
        "$tool" -m zipfile -e "$archive" "$dest" && return 0
    done
    error "Could not extract ${archive##*/}: install unzip, or make bsdtar, PowerShell or Python available"
}

# Install a single component
install_component() {
    local component="$1" os="$2" arch="$3"
    local asset_name download_url tmpdir

    tmpdir="$(mktemp -d)"
    trap "rm -rf '$tmpdir'" EXIT

    case "$component" in
        weed)
            asset_name="$(go_asset_name "$os" "$arch")"
            download_url="https://github.com/${REPO}/releases/download/${VERSION}/${asset_name}"
            download "$download_url" "${tmpdir}/${asset_name}"

            info "Extracting ${asset_name}..."
            case "$asset_name" in
                *.zip) extract_zip "${tmpdir}/${asset_name}" "$tmpdir" ;;
                *)     tar xzf "${tmpdir}/${asset_name}" -C "$tmpdir" ;;
            esac

            # The Go release action puts the binary inside a directory
            local weed_bin
            weed_bin="$(find "$tmpdir" -name 'weed' -type f | head -1)"
            if [ -z "$weed_bin" ]; then
                weed_bin="$(find "$tmpdir" -name 'weed.exe' -type f | head -1)"
            fi
            if [ -z "$weed_bin" ]; then
                error "Could not find weed binary in archive"
            fi

            chmod +x "$weed_bin"
            local dest_name="weed"
            if [ "$os" = "windows" ]; then
                dest_name="weed.exe"
            fi
            install_binary "$weed_bin" "$dest_name"
            ok "Installed weed to ${INSTALL_DIR}/${dest_name}"
            ;;

        volume-rust)
            rust_volume_platform_supported "$os" "$arch" || error "The Rust volume server is not available for ${os}/${arch}"

            asset_name="$(rust_asset_name "$os" "$arch")"
            download_url="https://github.com/${REPO}/releases/download/${VERSION}/${asset_name}"
            download "$download_url" "${tmpdir}/${asset_name}"

            info "Extracting ${asset_name}..."
            if [ "$os" = "windows" ]; then
                extract_zip "${tmpdir}/${asset_name}" "$tmpdir"
            else
                tar xzf "${tmpdir}/${asset_name}" -C "$tmpdir"
            fi

            local rust_bin
            if [ "$LARGE_DISK" = true ]; then
                rust_bin="$(find "$tmpdir" -name 'weed-volume-large-disk*' -type f | head -1)"
            else
                rust_bin="$(find "$tmpdir" -name 'weed-volume-normal*' -type f | head -1)"
            fi
            if [ -z "$rust_bin" ]; then
                rust_bin="$(find "$tmpdir" -name 'weed-volume*' -type f | head -1)"
            fi
            if [ -z "$rust_bin" ]; then
                error "Could not find weed-volume binary in archive"
            fi

            chmod +x "$rust_bin"
            local dest_name="weed-volume"
            if [ "$os" = "windows" ]; then
                dest_name="weed-volume.exe"
            fi
            install_binary "$rust_bin" "$dest_name"
            VOLUME_INSTALLED=true
            ok "Installed weed-volume to ${INSTALL_DIR}/${dest_name}"
            ;;

        worker-rust)
            # Published for linux only: the worker runs beside the cluster it
            # maintains, and its dependency tree makes every extra target an
            # expensive build.
            case "$os" in
                linux) ;;
                *) error "Rust maintenance worker is not available for ${os}. Supported: linux" ;;
            esac
            case "$arch" in
                amd64|arm64) ;;
                *) error "Rust maintenance worker is not available for ${arch}. Supported: amd64, arm64" ;;
            esac

            asset_name="$(worker_asset_name "$os" "$arch")"
            download_url="https://github.com/${REPO}/releases/download/${VERSION}/${asset_name}"
            download "$download_url" "${tmpdir}/${asset_name}"

            info "Extracting ${asset_name}..."
            tar xzf "${tmpdir}/${asset_name}" -C "$tmpdir"

            local worker_bin
            worker_bin="$(find "$tmpdir" -name 'weed-worker' -type f | head -1)"
            if [ -z "$worker_bin" ]; then
                error "Could not find weed-worker binary in archive"
            fi

            chmod +x "$worker_bin"
            install_binary "$worker_bin" "weed-worker"
            WORKER_INSTALLED=true
            ok "Installed weed-worker to ${INSTALL_DIR}/weed-worker"
            ;;

        vector)
            vector_platform_supported "$os" "$arch" || error "The vector engine is not available for ${os}/${arch}"

            asset_name="$(vector_asset_name "$os" "$arch")"
            download_url="https://github.com/${REPO}/releases/download/${VERSION}/${asset_name}"
            download "$download_url" "${tmpdir}/${asset_name}"

            info "Extracting ${asset_name}..."
            local vector_name="weed-vector"
            if [ "$os" = "windows" ]; then
                extract_zip "${tmpdir}/${asset_name}" "$tmpdir"
                vector_name="weed-vector.exe"
            else
                tar xzf "${tmpdir}/${asset_name}" -C "$tmpdir"
            fi
            local vector_bin
            vector_bin="$(find "$tmpdir" -name "$vector_name" -type f | head -1)"
            [ -n "$vector_bin" ] || error "Could not find $vector_name binary in archive"
            chmod +x "$vector_bin"
            install_binary "$vector_bin" "$vector_name"
            VECTOR_INSTALLED=true
            ok "Installed weed-vector to ${INSTALL_DIR}/weed-vector"
            ;;

        *)
            error "Unknown component: ${component}. Use: weed, volume-rust, worker-rust, vector, all"
            ;;
    esac

    # The trap is per-process, so a later component's would replace this one and
    # leave the earlier extraction behind. Clean up here and hand the trap back;
    # the error paths above exit, which still fires it.
    rm -rf "$tmpdir"
    trap - EXIT
}

# Copy binary to install dir, using sudo if needed
install_binary() {
    local src="$1" name="$2"
    local dest="${INSTALL_DIR}/${name}"

    mkdir -p "$INSTALL_DIR" 2>/dev/null || true

    if [ -w "$INSTALL_DIR" ]; then
        cp "$src" "$dest"
    else
        info "Need elevated permissions to write to ${INSTALL_DIR}"
        sudo cp "$src" "$dest"
    fi
    chmod +x "$dest" 2>/dev/null || sudo chmod +x "$dest"
}

main() {
    info "SeaweedFS Installer"

    read -r os arch <<< "$(detect_platform)"
    info "Detected platform: ${os}/${arch}"

    if [ -z "$VERSION" ]; then
        info "Resolving latest release..."
        VERSION="$(get_latest_version)"
        if [ -z "$VERSION" ]; then
            error "Could not determine latest version. Specify with --version"
        fi
    fi
    info "Version: ${VERSION}"

    if [ "$LARGE_DISK" = true ]; then
        info "Variant: large disk (8TB max volume)"
    else
        info "Variant: normal (32GB max volume)"
    fi

    case "$COMPONENT" in
        all)
            install_component "weed" "$os" "$arch"
            if rust_volume_platform_supported "$os" "$arch"; then
                install_component "volume-rust" "$os" "$arch"
            else
                warn "Skipping the Rust volume server: no build for ${os}/${arch}"
            fi
            # The worker is published for linux amd64/arm64 only, and only by
            # releases new enough to carry it; skip either case rather than fail
            # an install that has already put two binaries in place.
            if [ "$os" != "linux" ] || { [ "$arch" != "amd64" ] && [ "$arch" != "arm64" ]; }; then
                warn "Skipping the Rust maintenance worker: no build for ${os}/${arch}"
            elif ! asset_exists "https://github.com/${REPO}/releases/download/${VERSION}/$(worker_asset_name "$os" "$arch")"; then
                warn "Skipping the Rust maintenance worker: ${VERSION} does not carry one"
            else
                install_component "worker-rust" "$os" "$arch"
            fi
            if ! vector_platform_supported "$os" "$arch"; then
                warn "Skipping the vector engine: no build for ${os}/${arch}"
            elif ! asset_exists "https://github.com/${REPO}/releases/download/${VERSION}/$(vector_asset_name "$os" "$arch")"; then
                warn "Skipping the vector engine: ${VERSION} does not carry one"
            else
                install_component "vector" "$os" "$arch"
            fi
            ;;
        *)
            install_component "$COMPONENT" "$os" "$arch"
            ;;
    esac

    echo ""
    ok "Installation complete!"
    if [ "$COMPONENT" = "weed" ] || [ "$COMPONENT" = "all" ]; then
        info "  weed:            ${INSTALL_DIR}/weed"
    fi
    if [ "$VOLUME_INSTALLED" = true ]; then
        info "  weed-volume:  ${INSTALL_DIR}/weed-volume"
    fi
    if [ "$WORKER_INSTALLED" = true ]; then
        info "  weed-worker:     ${INSTALL_DIR}/weed-worker"
    fi
    if [ "$VECTOR_INSTALLED" = true ]; then
        info "  weed-vector:     ${INSTALL_DIR}/weed-vector"
    fi
    echo ""
    info "Quick start:"
    info "  weed master                          # Start master server"
    info "  weed volume -mserver=localhost:9333   # Start Go volume server"
    if [ "$VOLUME_INSTALLED" = true ]; then
        info "  weed-volume -mserver localhost:9333 # Start Rust volume server"
    fi
    if [ "$WORKER_INSTALLED" = true ]; then
        info "  weed-worker --admin localhost:12535  # Start the Rust maintenance worker"
    fi
    if [ "$VECTOR_INSTALLED" = true ]; then
        info "  weed-vector --help                   # The vector engine for S3 vector buckets"
    fi
}

main
