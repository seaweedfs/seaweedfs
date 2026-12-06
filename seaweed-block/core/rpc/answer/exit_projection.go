package answer

import "google.golang.org/grpc/codes"

// One projection owns exits. Classification and recovery are decided before
// this projection; a legacy exit never makes an ambiguous operation safe.
var canonicalExits = map[string]int{
	"remote_unavailable": 75, "outcome_unknown": 3, "not_authorized": 5,
	"local_configuration": 78, "canceled": 1, "deadline_exceeded": 1,
	"readout_unproven": 4, "bad_request": 2, "domain_refusal": 1,
	"domain_precondition": 1,
	"lease_barrier":       75,
	"retryable_refusal":   75,
}

// LegacyExit is a documented v1.1.x wire exception, removed in v1.2.
// Command is the registry contract for that command, never an adapter table.
type LegacyExit struct {
	Command                   Contract
	Class                     string
	Exit                      int
	Source, Reason, RemovedIn string
}

var legacyExits = []LegacyExit{
	{Chunk, "cut_busy", 4, "docs/releases/v1.1.1.md", "A cut refused before admission because its slot is busy documents exit 4; this is distinct from readout_unproven.", "v1.2"},
	{Failover, "remote_unavailable", 3, "docs/standalone-deployment.md", "Failover requires reading the current authority line before another move even when its RPC was unsent.", "v1.2"},
	{Failover, "deadline_exceeded", 3, "docs/standalone-deployment.md", "A caller deadline before sending also requires reading the current authority line before another move.", "v1.2"},
	{ChunkVerify, "outcome_unknown", 1, "docs/standalone-deployment.md", "Incomplete verification must not share exit 3 with a completed scan containing findings; JSON retains the failure class.", "v1.2"},
	{VolumeCreate, "bad_request", 78, "docs/standalone-deployment.md", "Create documents server refusal as 78; local argument parsing remains 2.", "v1.2"},
	{VolumeResolve, "bad_request", 78, "docs/standalone-deployment.md", "Resolve documents definite server refusal as 78; local argument parsing remains 2.", "v1.2"},
	{VolumeCreate, "outcome_unknown", 75, "docs/standalone-deployment.md", "Identical create reuses the recorded layout identity and compatible spec; binding/placement do not overwrite another assignment. Preserve all original settings.", "v1.2"},
	{VolumeCreate, "domain_refusal", 78, "docs/standalone-deployment.md", "Documented definite create refusal; no new placement is attempted after refusal.", "v1.2"},
	{VolumeCreate, "domain_precondition", 78, "docs/standalone-deployment.md", "Documented definite create refusal, including format admission.", "v1.2"},
	{VolumeCreate, "not_authorized", 78, "docs/standalone-deployment.md", "Create documents definite refusal as 78.", "v1.2"},
	{VolumeResolve, "outcome_unknown", 75, "docs/standalone-deployment.md", "The documented unknown answer is a read-only query; retry cannot create an operation.", "v1.2"},
	{VolumeResolve, "domain_refusal", 78, "docs/standalone-deployment.md", "Resolve documents definite refusal, not-found and invalid identity as 78.", "v1.2"},
	{VolumeResolve, "domain_precondition", 78, "docs/standalone-deployment.md", "Resolve documents definite refusal as 78.", "v1.2"},
	{VolumeResolve, "not_authorized", 78, "docs/standalone-deployment.md", "Resolve documents definite refusal as 78.", "v1.2"},
	{Cluster, "domain_precondition", 2, "docs/operations-manual.md", "Finalize and retire-host document typed precondition refusal as 2.", "v1.2"},
}

// LegacyExits returns the compatibility grid, including its removal boundary.
func LegacyExits() []LegacyExit { return append([]LegacyExit(nil), legacyExits...) }

func exitClass(kind Kind, policy Policy) string {
	if kind.Contract == Chunk && kind.Name == ChunkConflictRefusal.Name {
		return "retryable_refusal"
	}
	if kind.Contract == Chunk && kind.Name == "server_domain" && kind.ServerCode == "cut_busy" {
		return "cut_busy"
	}
	if kind.Name == "server_domain" && kind.ServerCode == "forbidden" {
		return "not_authorized"
	}
	if kind.Name == "server_domain" && policy.Code == "remote_unavailable" && !policy.Retryable {
		return "domain_refusal"
	}
	if kind.Name == "delete_lease_barrier" || kind.Name == "server_domain" && kind.ServerCode == "not_admitted" && kind.ServerRetryable && kind.Contract == Chunk {
		return "lease_barrier"
	}
	if kind.Name == Credential.Name || kind.Name == Configuration.Name {
		return "local_configuration"
	}
	if kind.Name == rpcKindKey(codes.FailedPrecondition).Name || kind.Name == "http/409" || kind.Name == "http/412" || kind.Name == "http/428" {
		return "domain_precondition"
	}
	if _, listed := canonicalExits[policy.Code]; listed {
		return policy.Code
	}
	if kind.Name == Guard("unsupported_error_code").Name {
		return "outcome_unknown"
	}
	return "domain_refusal"
}

func projectExit(kind Kind, policy Policy) int {
	class := exitClass(kind, policy)
	exit := canonicalExits[class]
	for _, legacy := range legacyExits {
		if legacy.Command == kind.Contract && legacy.Class == class {
			if legacy.Exit == 75 && kind.Name == "server_domain" && !policy.Retryable {
				continue
			}
			return legacy.Exit
		}
	}
	return exit
}
