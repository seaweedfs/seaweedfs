// Package s3_sse holds the server-side encryption (SSE) pieces that gateways
// other than S3 share with weed/s3api: the SSE-S3 key manager, the SSE-S3 and
// SSE-KMS key types and their metadata codecs, the AES-CTR readers, per-chunk
// metadata stamping, decryption of stored entries, and the bucket default
// encryption lookup.
//
// It must not import weed/s3api or weed/server: weed/s3api imports
// weed/server, so a gateway in weed/server (WebDAV) could not use it
// otherwise. HTTP header parsing, s3err mapping and copy strategies stay in
// weed/s3api.
package s3_sse
