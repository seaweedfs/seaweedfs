#!/usr/bin/env bash
set -euo pipefail

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
CHART=${SEAWEEDFS_CHART:-$ROOT/../../k8s/charts/seaweedfs}
NAMESPACE=${SEAWEEDFS_NAMESPACE:-seaweedfs}
RELEASE=${SEAWEEDFS_RELEASE:-seaweedfs}
PROFILE=${MINIKUBE_PROFILE:-seaweedfs-podman-smoke}
LOCAL_PORT=${SEAWEEDFS_LOCAL_PORT:-8333}
ENDPOINT="http://127.0.0.1:$LOCAL_PORT"

for tool in minikube kubectl helm tofu curl python3; do
  command -v "$tool" >/dev/null || {
    echo "missing required tool: $tool" >&2
    exit 1
  }
done

if [ ! -e "$CHART" ]; then
  echo "SeaweedFS chart not found: $CHART (set SEAWEEDFS_CHART)" >&2
  exit 1
fi
helm show chart "$CHART" >/dev/null

MINIKUBE_ROOTLESS=true minikube -p "$PROFILE" status >/dev/null 2>&1 || {
  echo "Minikube profile $PROFILE is unavailable. Start it with the host-compatible driver." >&2
  exit 2
}
kubectl config use-context "$PROFILE" >/dev/null

kubectl get namespace "$NAMESPACE" >/dev/null 2>&1 || kubectl create namespace "$NAMESPACE"
if ! kubectl -n "$NAMESPACE" get secret seaweedfs-iam-config >/dev/null 2>&1; then
  IAM_CONFIG=$(mktemp)
  trap 'rm -f -- "$IAM_CONFIG"' EXIT
  python3 - "$IAM_CONFIG" <<'PY'
import base64
import json
import os
import secrets
import sys

config = {
    "sts": {
        "issuer": "https://seaweedfs.test",
        "signingKey": base64.b64encode(secrets.token_bytes(32)).decode("ascii"),
    },
    "roleStore": {"storeType": "memory"},
    "oidcProviderStore": {"storeType": "memory"},
}
with open(sys.argv[1], "w", encoding="utf-8") as config_file:
    json.dump(config, config_file)
os.chmod(sys.argv[1], 0o600)
PY
  kubectl -n "$NAMESPACE" create secret generic seaweedfs-iam-config \
    --from-file=iam-config.json="$IAM_CONFIG" \
    --dry-run=client -o yaml | kubectl apply -f -
  rm -f -- "$IAM_CONFIG"
  trap - EXIT
fi
helm upgrade --install "$RELEASE" "$CHART" \
  --namespace "$NAMESPACE" \
  --values "$ROOT/test-fixtures/minikube-values.yaml" \
  --wait --timeout 10m

kubectl -n "$NAMESPACE" rollout status deployment/"$RELEASE"-all-in-one --timeout=5m

PORT_FORWARD_LOG=$(mktemp)
kubectl -n "$NAMESPACE" port-forward --address 127.0.0.1 service/"$RELEASE"-all-in-one "$LOCAL_PORT":8333 >"$PORT_FORWARD_LOG" 2>&1 &
PF_PID=$!
cleanup() {
  kill "$PF_PID" 2>/dev/null || true
  rm -f -- "$PORT_FORWARD_LOG"
  if [[ -n "${TMP_CONFIG:-}" ]]; then
    rm -f -- "$TMP_CONFIG"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

attempt=1
while [ "$attempt" -le 30 ]; do
  if ! kill -0 "$PF_PID" 2>/dev/null; then
    echo "kubectl port-forward exited:" >&2
    cat "$PORT_FORWARD_LOG" >&2
    exit 1
  fi
  if grep -q "Forwarding from 127.0.0.1:$LOCAL_PORT" "$PORT_FORWARD_LOG" &&
    curl -sS --max-time 1 -o /dev/null "$ENDPOINT/" 2>/dev/null; then
    break
  fi
  attempt=$((attempt + 1))
  sleep 1
done
if [ "$attempt" -gt 30 ]; then
  echo "SeaweedFS S3 gateway did not become ready on $ENDPOINT" >&2
  cat "$PORT_FORWARD_LOG" >&2
  exit 1
fi

mkdir -p "$ROOT/bin"
(cd "$ROOT" && go build -o bin/terraform-provider-seaweedfs .)

TMP_CONFIG=$(mktemp)
cat >"$TMP_CONFIG" <<EOF
provider_installation {
  dev_overrides {
    "seaweedfs/seaweedfs" = "$ROOT/bin"
  }
  direct {}
}
EOF

export TF_CLI_CONFIG_FILE="$TMP_CONFIG"
export TF_IN_AUTOMATION=1
cd "$ROOT/examples/full"
tofu validate
tofu apply -input=false -auto-approve \
  -var="seaweedfs_endpoint=$ENDPOINT" \
  -var="admin_access_key=terraform-admin" \
  -var="admin_secret_key=terraform-admin-secret-key-000000000001"
tofu plan -input=false -detailed-exitcode \
  -var="seaweedfs_endpoint=$ENDPOINT" \
  -var="admin_access_key=terraform-admin" \
  -var="admin_secret_key=terraform-admin-secret-key-000000000001"
