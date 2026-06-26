# Current Plan: Phase 77 Returned-Replica Failback Runtime Contract

Status: complete.

## Goal

Phase 76 added the status-only failback executor boundary. Phase 77 adds the
typed runtime contract and opt-in execution-policy gate for future real
failback.

Default behavior remains disabled and status-only. The runtime path is available
only when an explicit executable target and explicit execution-policy flags are
present.

## Deliverables

### D1: Executable Target Contract

`SwBlockReplicaFailback.spec` now admits the fields needed to distinguish an
ordinary disabled target from a future executable target:

```text
failbackDecision=disabled|enabled
failbackReason
failbackMutationAllowed
runtimeEndpoint
```

The Phase 75 target owner still creates disabled targets:

```text
failbackDecision=disabled
failbackReason=failback_policy_disabled
failbackMutationAllowed=false
```

### D2: Runtime Contract

Added:

```text
FailbackRuntime
FailbackRuntimeRequest
FailbackRuntimeResult
HTTPFailbackRuntime
```

Runtime request carries:

```text
volumeName
volumeID
pvcName
replicaID
runtimeEndpoint
ackEligible
frontendFencedBeforeFailback
durableFrontierCovered
noCrossVolumeIdentityChange
```

Runtime result must return terminal evidence:

```text
failbackStarted=true
authorityEpochAdvanced=true
singlePrimaryAfterFailback=true
publishTargetSwappedAfterFailback=true
noStorageMutation=true
noCrossVolumeIdentityChange=true
```

If any terminal evidence is missing, the executor writes blocked status and
does not claim failback.

### D3: Execution Policy Gate

`sw-block ops failback-executor` now has explicit execution flags:

```text
--enable-execution
--execution-policy
--failback-runtime-url <url>
```

Execution remains blocked unless both `--enable-execution` and
`--execution-policy` are set. Passing `--failback-runtime-url` without
execution is rejected.

### D4: Gate

Added:

```text
scripts/run-phase77-failback-runtime-contract-gate.sh
testops/scenarios/failback-runtime-contract-chain.yaml
```

The gate proves:

```text
default executor still disabled
execution policy blocks without enable
explicit enabled target invokes runtime
runtime failure does not claim failback
invalid terminal evidence does not claim failback
HTTP runtime posts/decodes contract
target writer serializes runtime fields
storage_mutation_allowed=false
```

## Non-Claims

Phase 77 does not implement:

```text
real blockmaster failback endpoint
real authority epoch mutation
real primary reassignment
real publish-target swap
blockvolume frontend switching
storage/workload mutation
NVMe ANA behavior
```

The successful runtime path in tests uses a fake/HTTP test runtime to validate
the contract shape only.

## Verification

```text
go test ./core/ops -run "TestFailbackExecutor|TestHTTPFailbackRuntime|TestFailbackTargetOwner|TestPhase75SwBlockReplicaFailbackTargetSchema|TestKubernetesStatusClientCreatesSwBlockReplicaFailbackWithoutStatus" -count=1 -v
go test ./cmd/sw-block -run "TestOpsFailbackExecutor|TestOpsFailbackTargetOwner" -count=1 -v
go test ./core/ops ./cmd/sw-block
helm lint charts/seaweed-block
"C:\Program Files\Git\bin\bash.exe" scripts/run-phase77-failback-runtime-contract-gate.sh .
C:\work\swblock.exe validate testops\scenarios\failback-runtime-contract-chain.yaml
```

Terminal evidence:

```text
phase77_failback_runtime_contract_status=ok
core_ops_failback_runtime_tests=pass
cmd_failback_runtime_tests=pass
failback_runtime_contract_schema_locked=true
failback_runtime_endpoint_field=true
failback_enabled_target_schema=true
failback_execution_policy_gate=true
failback_runtime_invoked_only_when_enabled=true
failback_runtime_failure_no_false_failback=true
failback_runtime_invalid_terminal_evidence_no_false_failback=true
failback_attempts=1
failback_started=true
authority_epoch_advanced=true
single_primary_after_failback=true
publish_target_swapped_after_failback=true
storage_mutation_allowed=false
```

## Next

The next phase should add the first real product-owned failback endpoint or
authority-owner seam. It must mutate only authority state, prove epoch advance
and single-primary state, and still avoid storage/workload mutation.
