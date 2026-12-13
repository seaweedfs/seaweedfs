#!/bin/sh

# The first argument that is not a flag, e.g. mount in "-v=4 mount ...".
weedCommand() {
  for arg in "$@"; do
    case "$arg" in
      -*) ;;
      *) echo "$arg"; return ;;
    esac
  done
}

# Fix permissions for mounted volumes
# If /data is mounted from host, it might have different ownership
# Fix this by ensuring seaweed user owns the directory
# weed mount keeps root: the FUSE mount itself needs it.
if [ "$(id -u)" = "0" ] && [ "$(weedCommand "$@")" != "mount" ]; then
  # Running as root, check and fix permissions if needed
  SEAWEED_UID=$(id -u seaweed)
  SEAWEED_GID=$(id -g seaweed)
  
  # Verify seaweed user and group exist
  if [ -z "$SEAWEED_UID" ] || [ -z "$SEAWEED_GID" ]; then
    echo "Error: 'seaweed' user or group not found. Cannot fix permissions." >&2
    exit 1
  fi
  
  DATA_UID=$(stat -c '%u' /data 2>/dev/null)
  DATA_GID=$(stat -c '%g' /data 2>/dev/null)

  # Only run chown -R if ownership doesn't already match (avoids expensive
  # recursive chown on subsequent starts, and is a no-op on OpenShift when
  # fsGroup has already set correct ownership on the PVC).
  if [ "$DATA_UID" != "$SEAWEED_UID" ] || [ "$DATA_GID" != "$SEAWEED_GID" ]; then
    echo "Fixing /data ownership for seaweed user (uid=$SEAWEED_UID, gid=$SEAWEED_GID)"
    if ! chown -R seaweed:seaweed /data; then
      echo "Warning: Failed to change ownership of /data. This may cause permission errors." >&2
      echo "If /data is read-only or has mount issues, the application may fail to start." >&2
    fi
  fi
  
  # A restrictive Docker daemon umask can leave these 0600, and the resolver
  # then falls back to a nameserver on localhost once privileges are dropped.
  for f in /etc/resolv.conf /etc/hosts; do
    if [ -f "$f" ] && ! su-exec seaweed test -r "$f"; then
      chmod a+r "$f" 2>/dev/null
    fi
  done

  # Use su-exec to drop privileges and run as seaweed user
  exec su-exec seaweed "$0" "$@"
fi

# FIPS 140-3 mode is on by default, for the Go processes and the Rust
# binaries alike. To pick another mode: docker run -e WEED_FIPS_MODE=off (or
# strict). A fips.mode in security.toml alone cannot change it, since Go
# processes would still get this mode's fips140 and refuse to start.
# WEED_FIPS_MODE_DEFAULT is the mode when nothing else sets one; set it empty
# to leave every process in its own default (fips140=off for Go, off for Rust).
# A fips140 the caller puts in GODEBUG still picks the mode, for the Rust
# binaries as well, unless WEED_FIPS_MODE is set, but is deprecated and warns;
# a Go process refuses to start when its fips140 differs from WEED_FIPS_MODE or
# fips.mode.
# Transparent huge pages are a host-wide setting this image cannot change; to
# turn them off for this process only, append GODEBUG=disablethp=1.
export WEED_FIPS_MODE_DEFAULT="${WEED_FIPS_MODE_DEFAULT-on}"
godebug_fips140="$(printf '%s\n' "$GODEBUG" | tr ',' '\n' | sed -n 's/^fips140=/=/p' | tail -n 1)"
case "$godebug_fips140" in
  =off | =) WEED_FIPS_MODE_DEFAULT=off ;;
  =on | =debug) WEED_FIPS_MODE_DEFAULT=on ;;
  =only) WEED_FIPS_MODE_DEFAULT=strict ;;
esac
if [ -n "$godebug_fips140" ] && [ -z "$WEED_FIPS_MODE" ]; then
  echo "Warning: choosing the FIPS mode with GODEBUG=fips140 is deprecated; set WEED_FIPS_MODE=off, on or strict, which also covers the Rust binaries when they start without this entrypoint." >&2
fi
case "${WEED_FIPS_MODE:-$WEED_FIPS_MODE_DEFAULT}" in
  off) fips140=off ;;
  on) fips140=on ;;
  strict) fips140=only ;;
  *) fips140= ;;
esac
export GODEBUG="${fips140:+fips140=$fips140}${fips140:+${GODEBUG:+,}}${GODEBUG}"

for f in /etc/resolv.conf /etc/hosts; do
  if [ -f "$f" ] && [ ! -r "$f" ]; then
    echo "Warning: $f is not readable by uid $(id -u), so host name lookups may fail. Make it world-readable (0644)." >&2
  fi
done

isArgPassed() {
  # Match both `-flag` and `--flag` (and their `=value` forms): the Go fla9
  # library accepts both, and users may pick either form on the CLI.
  arg="$1"
  argWithEqualSign="$1="
  argDouble="-$1"
  argDoubleWithEqualSign="-$1="
  shift
  while [ $# -gt 0 ]; do
    passedArg="$1"
    shift
    case $passedArg in
    "$arg"|"$argDouble")
      return 0
      ;;
    "$argWithEqualSign"*|"$argDoubleWithEqualSign"*)
      return 0
      ;;
    esac
  done
  return 1
}

case "$1" in

  'master')
  	ARGS="-mdir=/data -volumeSizeLimitMB=1024"
  	shift
  	exec /usr/bin/weed -logtostderr=true master $ARGS "$@"
	;;

  'volume')
  	ARGS="-dir=/data -max=0"
  	if isArgPassed "-max" "$@"; then
  	  ARGS="-dir=/data"
  	fi
  	shift
  	exec /usr/bin/weed -logtostderr=true volume $ARGS "$@"
	;;

  'volume-rust')
  	ARGS="-dir /data -max 0"
  	if isArgPassed "-max" "$@"; then
  	  ARGS="-dir /data"
  	fi
  	shift
  	if [ ! -s /usr/bin/weed-volume ]; then
  	  echo "Error: Rust volume server is not available on this platform ($(uname -m))." >&2
  	  echo "Use 'volume' for the Go volume server instead." >&2
  	  exit 1
  	fi
  	exec /usr/bin/weed-volume $ARGS "$@"
	;;

  'worker-rust')
  	shift
  	if [ ! -s /usr/bin/weed-worker ]; then
  	  echo "Error: Rust maintenance worker is not available on this platform ($(uname -m))." >&2
  	  echo "Use 'worker' for the Go maintenance worker instead." >&2
  	  exit 1
  	fi
  	exec /usr/bin/weed-worker "$@"
	;;

  'vector')
  	shift
  	if [ ! -s /usr/bin/weed-vector ]; then
  	  echo "Error: the vector engine is not available on this platform ($(uname -m))." >&2
  	  exit 1
  	fi
  	# The gateway dials the engine from another container, so not loopback.
  	if [ -z "$WEED_VECTOR_LISTEN" ] && ! isArgPassed "-listen" "$@"; then
  	  set -- --listen 0.0.0.0:8090 "$@"
  	fi
  	exec /usr/bin/weed-vector "$@"
	;;

  'server')
  	ARGS="-dir=/data -volume.max=0 -master.volumeSizeLimitMB=1024"
  	if isArgPassed "-volume.max" "$@"; then
  	  ARGS="-dir=/data -master.volumeSizeLimitMB=1024"
  	fi
 	shift
  	exec /usr/bin/weed -logtostderr=true server $ARGS "$@"
  	;;

  'mini')
  	ARGS="-dir=/data"
  	if isArgPassed "-dir" "$@"; then
  	  ARGS=""
  	fi
  	shift
  	exec /usr/bin/weed -logtostderr=true mini $ARGS "$@"
  	;;

  'filer')
  	ARGS=""
  	shift
  	exec /usr/bin/weed -logtostderr=true filer $ARGS "$@"
	;;

  's3')
  	ARGS="-domainName=$S3_DOMAIN_NAME -key.file=$S3_KEY_FILE -cert.file=$S3_CERT_FILE"
  	shift
  	exec /usr/bin/weed -logtostderr=true s3 $ARGS "$@"
	;;

  'shell')
  	ARGS="-cluster=$SHELL_CLUSTER -filer=$SHELL_FILER -filerGroup=$SHELL_FILER_GROUP -master=$SHELL_MASTER -options=$SHELL_OPTIONS"
  	shift
  	exec echo "$@" | /usr/bin/weed -logtostderr=true shell $ARGS
  ;;

  *)
  	exec /usr/bin/weed "$@"
	;;
esac
