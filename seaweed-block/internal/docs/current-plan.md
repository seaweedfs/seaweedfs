# Current Plan: Phase 78 Failback Authority Runtime Seam

Status: complete.

## Goal

Phase 77 defined the typed failback runtime contract, but the success path was
still a fake/HTTP runtime claim. Phase 78 adds the first product-owned
authority runtime seam for returned-replica failback.

The seam is deliberately narrow:

```text
validated failback target
  -> expected-current authority guard
  -> Publisher.apply(IntentReassign)
  -> terminal evidence for epoch advance, single primary, and publish-target swap
```

Default behavior remains disabled/status-only. A normal
`SwBlockReplicaFailback` target created by the target owner is still not
executable. Execution requires explicit runtime fields and policy flags.

## Deliverables

### D1: Authority Runtime Seam

Added:

```text
core/authority.FailbackAuthorityRuntime
core/authority.FailbackRuntimeRequest
core/authority.FailbackRuntimeResult
```

The authority runtime requires:

```text
volumeID
replicaID
targetDataAddr
targetCtrlAddr
expectedCurrentReplicaID
expectedCurrentEpoch
ackEligible=true
frontendFencedBeforeFailback=true
durableFrontierCovered=true
noCrossVolumeIdentityChange=true
```

It rejects stale expected-current evidence before minting a new authority line.

### D2: Reassign Through Publisher

The runtime uses the existing authority owner path:

```text
Publisher.apply(AssignmentAsk{Intent: IntentReassign})
```

The result is accepted only when:

```text
authorityEpochAdvanced=true
singlePrimaryAfterFailback=true
publishTargetSwappedAfterFailback=true
noStorageMutation=true
noCrossVolumeIdentityChange=true
```

### D3: Target Endpoint and Expected-Current Contract

`SwBlockReplicaFailback.spec` now carries the runtime facts needed for a real
authority-owned failback:

```text
targetDataAddr
targetCtrlAddr
expectedCurrentReplicaID
expectedCurrentEpoch
```

Returned-replica projection now preserves data/control endpoint facts from
inventory evidence:

```text
VolumeInventoryReplicaInput
  -> ReplicaEvidence
  -> ReplicaFact
  -> ReturnedReplicaProjection
  -> SwBlockVolume.status.replicaReintegrations[]
  -> SwBlockReplicaFailback.spec
```

### D4: Execution Boundary

The executor still refuses to run by default. Executability requires all of:

```text
failbackDecision=enabled
failbackMutationAllowed=true
runtimeEndpoint
targetDataAddr
targetCtrlAddr
expectedCurrentReplicaID
expectedCurrentEpoch
--enable-execution
--execution-policy
--failback-runtime-url
```

Only the explicit runtime success path reports:

```text
authority_mutation_allowed=true
```

Default and dry-run paths continue to report:

```text
authority_mutation_allowed=false
storage_mutation_allowed=false
frontend_publication_allowed=false
```

### D5: Gate

Added:

```text
scripts/run-phase78-failback-authority-runtime-gate.sh
testops/scenarios/failback-authority-runtime-chain.yaml
```

The gate proves:

```text
authority failback reassign is minted through Publisher.apply
stale expected-current evidence is rejected
terminal preconditions are required
target endpoint fields are preserved
expected-current fields are required for executable targets
explicit runtime success is the only authority-mutating path
storage mutation remains false
frontend publication remains false
```

## Non-Claims

Phase 78 does not implement:

```text
automatic failback from the deployed controller loop
blockmaster HTTP/gRPC failback endpoint
blockvolume frontend switching
frontend publication after failback
storage rebuild/catch-up traffic
workload mutation
NVMe ANA behavior
```

It creates the authority-owned seam that a future product call-site can invoke.
The deployed default remains disabled/status-only.

## Verification

```text
go test ./core/authority -run "TestFailbackAuthorityRuntime" -count=1 -v
go test ./core/ops -run "TestFailbackExecutor|TestFailbackTargetOwner|TestHTTPFailbackRuntime|TestPhase46D2SwBlockVolumeReturnedReplicaSchema|TestPhase75SwBlockReplicaFailbackTargetSchema|TestKubernetesStatusClientCreatesSwBlockReplicaFailbackWithoutStatus" -count=1 -v
go test ./cmd/sw-block -run "TestOpsFailback" -count=1 -v
go test ./core/authority ./core/ops ./cmd/sw-block
helm lint charts/seaweed-block
"C:\Program Files\Git\bin\bash.exe" scripts/run-phase78-failback-authority-runtime-gate.sh .
C:\work\swblock.exe validate testops\scenarios\failback-authority-runtime-chain.yaml
```

Expected terminal evidence:

```text
phase78_failback_authority_runtime_status=ok
core_authority_failback_runtime_tests=pass
core_ops_failback_authority_runtime_tests=pass
cmd_failback_authority_runtime_tests=pass
authority_failback_reassign_minted=true
stale_expected_current_rejected=true
terminal_preconditions_required=true
failback_target_endpoint_fields=true
failback_target_expected_current_fields=true
executable_failback_requires_authority_endpoint=true
explicit_runtime_authority_mutation_allowed=true
authority_epoch_advanced=true
single_primary_after_failback=true
publish_target_swapped_after_failback=true
storage_mutation_allowed=false
frontend_publication_allowed=false
```

## Next

The next phase should add the product call-site that invokes this authority seam
from a real failback owner/controller path, still gated by explicit policy,
expected-current evidence, and terminal status evidence.
