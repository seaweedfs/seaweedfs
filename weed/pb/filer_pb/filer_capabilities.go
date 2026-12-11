package filer_pb

// CapabilityRenameNoReplace is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when StreamRenameEntry checks
// fail_if_target_exists and says so in fail_if_target_exists_checked. An older
// filer omits it, and replaces the target.
const CapabilityRenameNoReplace = "rename-noreplace"
