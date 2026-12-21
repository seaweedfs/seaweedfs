#!/bin/sh
# Writes <prefix>/share/rust/aws_lc_bindings.rs for an installed AWS-LC, the
# file aws-lc-fips-sys reads when AWS_LC_FIPS_SYS_SYSTEM_DIR points at it.
# Same bindgen arguments as AWS-LC's cmake/rust_bindings.cmake, which the
# validated source predates.
set -eu
prefix=$1
inc=$prefix/include
wrapper=$(mktemp -d)/rust_wrapper.h
{
  for h in "$inc"/openssl/*.h; do
    case "${h##*/}" in
      boringssl_prefix_symbols*|arm_arch.h|asm_base.h|target.h|ssl.h|ssl3.h|tls1.h|dtls1.h) ;;
      *) echo "#include <openssl/${h##*/}>" ;;
    esac
  done
  for h in "$inc"/openssl/experimental/*.h; do
    [ -e "$h" ] && echo "#include <openssl/experimental/${h##*/}>"
  done
} > "$wrapper"
mkdir -p "$prefix/share/rust"
bindgen \
  --allowlist-file '.*(/|\\)openssl((/|\\)[^/\\]+)+\.h' \
  --allowlist-file '.*(/|\\)rust_wrapper\.h' \
  --rustified-enum point_conversion_form_t \
  --default-macro-constant-type signed \
  --with-derive-default --with-derive-partialeq --with-derive-eq \
  --generate functions,types,vars,methods,constructors,destructors \
  --rust-target 1.70 \
  "$wrapper" --output "$prefix/share/rust/aws_lc_bindings.rs" -- -I"$inc"
