package dash

import "time"

// PortalPage is what the object portal shows: the buckets of the signed-in S3
// user, or one page of a bucket when Bucket is set.
type PortalPage struct {
	AccessKey string
	Error     string
	Buckets   []PortalBucket

	Bucket  string
	Prefix  string
	Parents []PortalFolder
	Folders []PortalFolder
	Objects []PortalObject

	NextToken string
}

type PortalBucket struct {
	Name      string
	CreatedAt time.Time
}

type PortalFolder struct {
	Name   string
	Prefix string
}

type PortalObject struct {
	Name         string
	Key          string
	Size         int64
	LastModified time.Time
}
