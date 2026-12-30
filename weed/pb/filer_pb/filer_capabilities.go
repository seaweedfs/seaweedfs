package filer_pb

// CapabilityAppendConditions is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when AppendToEntry checks
// must_exist and expected_inode and says so in conditions_checked. An older
// filer omits it, and creates the entry an append names.
const CapabilityAppendConditions = "append-conditions"

// CapabilityCreateChecksDirectory is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when CreateEntry looks for the
// directory of a new entry even with skip_check_parent_directory, and makes it
// again if it is gone. An older filer omits it, and stores the entry below a
// directory that does not exist, where no listing shows it.
const CapabilityCreateChecksDirectory = "create-checks-directory"

// OfEveryFiler is the capability a filer reports while it and every other
// filer of its group have capability. Clients need it for one that no reply
// confirms: several filers can share an address, and another one than the filer
// that was asked may take the next request.
func OfEveryFiler(capability string) string {
	return "every-filer:" + capability
}

// CapabilityInodeIndex is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when it keeps rows for indexed
// entries, and has IndexInodes and LookupInode.
const CapabilityInodeIndex = "inode-index"

// CapabilityInodeIndexFromRoot is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when it also finds an entry with
// indexed_from_root without being told its bucket.
const CapabilityInodeIndexFromRoot = "inode-index-from-root"

// CapabilityLinkEntry is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when it has LinkEntry and checks
// link_must_exist of a CreateEntry.
const CapabilityLinkEntry = "link-entry"

// CapabilityRenameNoReplace is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when StreamRenameEntry checks
// fail_if_target_exists and says so in fail_if_target_exists_checked. An older
// filer omits it, and replaces the target.
const CapabilityRenameNoReplace = "rename-noreplace"

// CapabilityRenameByTarget is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when it takes a no-replace rename
// that another filer on its store forwards to it as the write owner of the
// target. A filer that only has CapabilityRenameNoReplace takes a forwarded
// rename as the write owner of the source, and refuses this one otherwise.
const CapabilityRenameByTarget = "rename-by-target"

// CapabilityRenameRunsAgain is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when StreamRenameEntry runs the
// rename of a directory again after its store refused it for a write to the
// directory, or to one below it. An older filer omits it, and the rename fails.
const CapabilityRenameRunsAgain = "rename-runs-again"

// CapabilityInodeCondition is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when it knows the IF_INODE,
// IF_EXTENDED_EXISTS and IF_EXTENDED_NOT_EXISTS conditions. An older filer
// omits it, and refuses every write that has one.
const CapabilityInodeCondition = "inode-condition"
