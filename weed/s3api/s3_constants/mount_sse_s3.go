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
