# Current Plan: Phase 82 Failback Executor gRPC Runtime

Status: complete.

## Goal

Phase 81 added a disabled-by-default blockmaster FailbackService RPC. Phase 82
wires the failback executor to call that RPC as a runtime transport, still
behind the existing explicit execution policy.

Default behavior remains status-only. A gRPC address alone is rejected unless
execution is explicitly requested.

## Deliverables

### D1: gRPC Runtime Client

Added:

```text
core/ops.GRPCFailbackRuntime
core/ops.NewGRPCFailbackRuntime
```

The runtime maps `ops.FailbackRuntimeRequest` to:

```text
control.FailbackService.ExecuteFailback
```

and maps `FailbackResponse` back to `ops.FailbackRuntimeResult`.

### D2: CLI Runtime Transport

Added:

```text
sw-block ops failback-executor --failback-runtime-grpc-addr <blockmaster-addr>
```

Guardrails:

```text
--failback-runtime-grpc-addr requires --enable-execution
--failback-runtime-url and --failback-runtime-grpc-addr are mutually exclusive
--execution-policy is still required for any execution
```

The existing HTTP runtime remains supported.

### D3: Gate

Added:

```text
scripts/run-phase82-failback-executor-grpc-runtime-gate.sh
testops/scenarios/failback-executor-grpc-runtime-chain.yaml
```

The gate proves:

```text
gRPC runtime calls FailbackService
request fields are mapped
response terminal evidence is mapped
CLI gRPC runtime writes failed_back status on terminal evidence
gRPC runtime requires --enable-execution
HTTP and gRPC transports are mutually exclusive
HTTP runtime still works
frontend publication remains false
storage mutation remains false
```

## Non-Claims

Phase 82 does not implement:

```text
chart-enabled failback executor gRPC address
automatic failback from the deployed controller loop
default-enabled failback RPC
blockvolume frontend switching
frontend publication after failback
storage rebuild/catch-up traffic
workload mutation
NVMe ANA behavior
```

## Verification

```text
go test ./core/ops -run "TestGRPCFailbackRuntime" -count=1 -v
go test ./cmd/sw-block -run "TestOpsFailbackExecutor(GRPCRuntimeWritesFailedBackStatus|RejectsGRPCRuntimeWithoutEnable|RejectsAmbiguousRuntimeTransports|RuntimeURLWritesFailedBackStatus)" -count=1 -v
go test ./core/authority ./core/ops ./core/host/master ./cmd/blockmaster ./cmd/sw-block
helm lint charts/seaweed-block
"C:\Program Files\Git\bin\bash.exe" scripts/run-phase82-failback-executor-grpc-runtime-gate.sh .
C:\work\swblock.exe validate testops\scenarios\failback-executor-grpc-runtime-chain.yaml
git diff --check
```

Terminal evidence:

```text
phase82_failback_executor_grpc_runtime_status=ok
core_ops_grpc_failback_runtime_tests=pass
cmd_failback_grpc_runtime_tests=pass
grpc_runtime_calls_failback_service=true
grpc_runtime_requires_address=true
cmd_grpc_runtime_writes_failed_back_status=true
cmd_grpc_runtime_requires_enable=true
cmd_rejects_ambiguous_runtime_transports=true
cmd_http_runtime_still_supported=true
grpc_runtime_request_fields_mapped=true
grpc_runtime_response_fields_mapped=true
execution_policy_still_required=true
http_grpc_runtime_mutually_exclusive=true
authority_mutation_allowed_only_with_execution_policy=true
frontend_publication_allowed=false
storage_mutation_allowed=false
```

## Next

The next phase should add Helm/chart wiring for this transport while keeping it
disabled by default, or run an integrated local blockmaster + executor smoke
with both flags explicitly enabled.
