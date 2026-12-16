package s3_constants

// MountSSES3CollectionQuery is the asserted collection of a SeaweedFS mount
// write. Its presence in a dedicated POST operation never selects placement.
const MountSSES3CollectionQuery = "weed-mount-sse-s3"

const MountSSES3InodeQuery = "weed-mount-inode"

const MountSSES3RevisionQuery = "weed-mount-revision"
const MountSSES3MtimeQuery = "weed-mount-mtime"
const MountSSES3UploadQuery = "weed-mount-upload"

// MountSSES3UploadKey identifies the last publication after a lost response.
const MountSSES3UploadKey = "seaweed.mount.upload"

// MountSSES3RangesQuery lists the half-open, whole-chunk replacements in a
// conditional mount POST. Older gateways reject the extra query parameter.
const MountSSES3RangesQuery = "weed-mount-ranges"

// MountSSES3Full opts a full replacement into placement tracking. No
// bytes from the previous revision are reused in this request.
const MountSSES3Full = "full"

// MountSSES3FullRequired identifies a definitive TTL refusal of a range
// POST. A generic 412 can also mean that another writer won the revision.
const MountSSES3FullRequired = "MountFullUploadRequired"

// MountSSES3LayoutKey binds a verified collection to the uploaded chunks.
// A copy to new needles or a native rewrite invalidates the binding.
const MountSSES3LayoutKey = SeaweedFSInternalPrefix + "mount-layout"
