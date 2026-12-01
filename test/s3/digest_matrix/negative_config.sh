#!/usr/bin/env bash
# Checks what strict FIPS mode refuses or leaves unchecked, in the Go
# components (GODEBUG=fips140=only) and the Rust volume server
# (WEED_FIPS_MODE=strict). Go's crypto/hmac refuses keys shorter than 112 bits
# (14 bytes) in that mode, so a component must refuse such a key at startup
# instead of failing (or panicking) on the first request that needs it.
#
#   master, filer, volume (Go), volume (Rust): started alone with a 10-byte
#     jwt.signing.key; each must exit non-zero within 20 s naming the mode.
#   volume (Go), volume (Rust): beside a master, with a valid key; an upload
#     whose Content-MD5 does not match its body must be stored (201), since
#     neither may compute MD5 in this mode and keeps the header unchecked.
#   s3: a fips140=only cluster with valid JWT keys and an identity whose
#     8-character secret makes a SigV4 signing key under 14 bytes; a request
#     signed with it must get an S3 error answer, not a dropped connection.
#
# Prints one line per component and exits non-zero if any check fails.
#   WEED, WEED_VOLUME, WORK_DIR  binaries and scratch dir
set -uo pipefail

WEED=${WEED:-weed}
WEED_VOLUME=${WEED_VOLUME:-weed-volume}
WORK_DIR=${WORK_DIR:-/tmp/seaweedfs-negative-config}
export GODEBUG=fips140=only WEED_FIPS_MODE=strict

rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR/short" "$WORK_DIR/valid"
printf '[jwt.signing]\nkey = "0123456789"\n' > "$WORK_DIR/short/security.toml"
printf '[jwt.signing]\nkey = "%s"\n' "$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')" \
  > "$WORK_DIR/valid/security.toml"
failures=0

# expect_refusal starts a component with the short key and reports whether it
# exited non-zero within 20 s naming the mode in its log: fips140=only for Go,
# fips.mode strict for Rust.
expect_refusal() {
  local name=$1; shift
  local log="$WORK_DIR/$name.log"
  (cd "$WORK_DIR/short" && exec "$@") > "$log" 2>&1 &
  local pid=$! status=
  for _ in $(seq 1 20); do
    if ! kill -0 "$pid" 2>/dev/null; then wait "$pid"; status=$?; break; fi
    sleep 1
  done
  if [ -z "$status" ]; then
    kill -KILL "$pid" 2>/dev/null; wait "$pid" 2>/dev/null
    echo "FAIL $name: still running after 20 s with a 10-byte jwt.signing.key"
    failures=$((failures + 1))
  elif [ "$status" -ne 0 ] && grep -q -E 'fips140=only|fips\.mode strict' "$log"; then
    echo "ok   $name: refused at startup (exit $status)"
  else
    echo "FAIL $name: exited $status without naming the FIPS mode; log tail:"
    tail -5 "$log" | sed 's/^/       /'
    failures=$((failures + 1))
  fi
}

mkdir -p "$WORK_DIR/m" "$WORK_DIR/f" "$WORK_DIR/vg" "$WORK_DIR/vr"
expect_refusal master "$WEED" master -port=19333 -mdir="$WORK_DIR/m" -peers=none
expect_refusal filer "$WEED" filer -master=127.0.0.1:19333 -port=18888 -defaultStoreDir="$WORK_DIR/f"
expect_refusal volume-go "$WEED" volume -master=127.0.0.1:19333 -port=18080 -dir="$WORK_DIR/vg"
expect_refusal volume-rust "$WEED_VOLUME" --master 127.0.0.1:19333 --port 18081 --port.grpc 28081 \
  --dir "$WORK_DIR/vr" --securityFile "$WORK_DIR/short/security.toml"

# expect_md5_unchecked starts a master on port $2 and the volume server "$@",
# both with the valid key, and uploads 1 KiB with a Content-MD5 that does not
# match it, using the master's write token; the volume server must store it.
expect_md5_unchecked() {
  local name=$1 mport=$2; shift 2
  local dir="$WORK_DIR/md5-$name" fid= url= auth= code=
  mkdir -p "$dir/m"
  (cd "$WORK_DIR/valid" && exec "$WEED" master -port="$mport" -mdir="$dir/m" -peers=none) > "$dir/master.log" 2>&1 &
  local master_pid=$!
  (cd "$WORK_DIR/valid" && exec "$@") > "$dir/volume.log" 2>&1 &
  local volume_pid=$!
  head -c 1024 /dev/urandom > "$dir/body"
  for _ in $(seq 1 30); do
    local assign
    assign=$(curl -s -m 5 -D "$dir/assign.hdr" "http://127.0.0.1:$mport/dir/assign")
    fid=$(echo "$assign" | sed -n 's/.*"fid":"\([^"]*\)".*/\1/p')
    url=$(echo "$assign" | sed -n 's/.*"url":"\([^"]*\)".*/\1/p')
    [ -n "$fid" ] && break
    sleep 1
  done
  auth=$(sed -n 's/^[Aa]uthorization: *\(.*\)$/\1/p' "$dir/assign.hdr" 2>/dev/null | tr -d '\r')
  if [ -n "$fid" ]; then
    code=$(curl -s -m 10 -o "$dir/upload.body" -w '%{http_code}' -H "Authorization: $auth" \
      -H "Content-MD5: AAAAAAAAAAAAAAAAAAAAAA==" -F "file=@$dir/body" "http://$url/$fid")
  fi
  if [ "$code" = 201 ]; then
    echo "ok   $name: a mismatched Content-MD5 is kept unchecked (HTTP 201)"
  else
    echo "FAIL $name: an upload with a mismatched Content-MD5 got HTTP ${code:-none}, want 201; $(head -c 200 "$dir/upload.body" 2>/dev/null)"
    failures=$((failures + 1))
  fi
  kill -TERM "$volume_pid" "$master_pid" 2>/dev/null; wait "$volume_pid" "$master_pid" 2>/dev/null
}

mkdir -p "$WORK_DIR/md5-vg" "$WORK_DIR/md5-vr"
expect_md5_unchecked volume-go 19340 "$WEED" volume -master=127.0.0.1:19340 -port=18090 -dir="$WORK_DIR/md5-vg"
expect_md5_unchecked volume-rust 19350 "$WEED_VOLUME" --master 127.0.0.1:19350 --port 18091 --port.grpc 28091 \
  --dir "$WORK_DIR/md5-vr" --securityFile "$WORK_DIR/valid/security.toml"

cat > "$WORK_DIR/valid/s3.json" <<'EOF'
{"identities":[{"name":"short","credentials":[{"accessKey":"shortsecretkey01","secretKey":"abcd1234"}],"actions":["Admin"]}]}
EOF
mkdir -p "$WORK_DIR/s"
(cd "$WORK_DIR/valid" && exec "$WEED" server -filer -s3 -ip=127.0.0.1 -dir="$WORK_DIR/s" \
  -master.port=29333 -volume.port=28080 -filer.port=28888 -s3.port=28000 -master.peers=none \
  -s3.config="$WORK_DIR/valid/s3.json") > "$WORK_DIR/s3.log" 2>&1 &
server_pid=$!
for _ in $(seq 1 60); do curl -s -o /dev/null http://127.0.0.1:28000/ && break; sleep 1; done
code=$(curl -s -o "$WORK_DIR/s3.body" -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" \
  --user shortsecretkey01:abcd1234 http://127.0.0.1:28000/)
curl_status=$?
if [ "$curl_status" -eq 0 ] && [ "${code:0:1}" = 4 ]; then
  echo "ok   s3: an 8-character secret gets HTTP $code ($(grep -o '<Code>[^<]*' "$WORK_DIR/s3.body" | cut -c7-))"
else
  echo "FAIL s3: an 8-character secret got curl exit $curl_status, HTTP $code (a dropped connection is a panic in the request)"
  failures=$((failures + 1))
fi
kill -TERM "$server_pid" 2>/dev/null; wait "$server_pid" 2>/dev/null

exit $((failures > 0))
