package ops

// WorkspaceVolumeAbsent is blockmaster's refusal text for a workspace call on
// a name that has no RF1 volume record. The master checks that the workspace
// RPC is enabled and the lifecycle store is open before it looks the name up,
// so a cluster check that probes an absent name reads this refusal as proof
// of both.
const WorkspaceVolumeAbsent = "workspace move requires an existing RF1 volume"
