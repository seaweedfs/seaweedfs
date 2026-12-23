package filer_pb

// CapabilityAppendConditions is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when AppendToEntry checks
// must_exist and expected_inode and says so in conditions_checked. An older
// filer omits it, and creates the entry an append names.
const CapabilityAppendConditions = "append-conditions"

// CapabilityRenameNoReplace is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when StreamRenameEntry checks
// fail_if_target_exists and says so in fail_if_target_exists_checked. An older
// filer omits it, and replaces the target.
const CapabilityRenameNoReplace = "rename-noreplace"

// CapabilityStoreChecksConditions is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when one transaction of its store
// both checks and applies an exclusive or conditional create, an update, and a
// file's delete with expected_extended. The store refuses the transaction once
// another filer has changed the entry, so of several filers on that store, which
// report one signature, any can take these writes. The delete of a remote-backed
// file or under a remote mount still relies on the filer's own locks. An older
// filer, and one on another kind of store, omits the capability.
const CapabilityStoreChecksConditions = "store-checks-conditions"
