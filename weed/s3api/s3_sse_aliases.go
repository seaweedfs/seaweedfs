package s3api

import "github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"

// The SSE key types, codecs, crypto readers and the SSE-S3 key manager live
// in the leaf package s3_sse, which gateways outside weed/s3api share. These
// aliases keep the names weed/s3api has always used.

type (
	SSES3Key              = s3_sse.SSES3Key
	SSES3KeyManager       = s3_sse.SSES3KeyManager
	KeyManagerFilerClient = s3_sse.KeyManagerFilerClient
	SSEKMSKey             = s3_sse.SSEKMSKey
	SSEKMSMetadata        = s3_sse.SSEKMSMetadata
	SSECMetadata          = s3_sse.SSECMetadata
	KMSDataKeyResult      = s3_sse.KMSDataKeyResult
	BucketKMSCache        = s3_sse.BucketKMSCache
	BucketKMSCacheEntry   = s3_sse.BucketKMSCacheEntry
)

const (
	SSES3Algorithm          = s3_sse.SSES3Algorithm
	SSES3KeySize            = s3_sse.SSES3KeySize
	SSES3KEKDirectory       = s3_sse.SSES3KEKDirectory
	SSES3KEKParentDir       = s3_sse.SSES3KEKParentDir
	SSES3KEKDirName         = s3_sse.SSES3KEKDirName
	SSES3KEKFileName        = s3_sse.SSES3KEKFileName
	SSES3KEKPassphraseEnv   = s3_sse.SSES3KEKPassphraseEnv
	DataKeySize             = s3_sse.DataKeySize
	BucketKeyCacheTTL       = s3_sse.BucketKeyCacheTTL
	RequireKeyCommitmentEnv = s3_sse.RequireKeyCommitmentEnv

	defaultKEKPath    = s3_sse.SSES3KEKPath
	sseS3KEKConfigKey = s3_sse.SSES3KEKConfigKey
	sseS3KeyConfigKey = s3_sse.SSES3KeyConfigKey
)

var (
	// SSE-S3
	GenerateSSES3Key                     = s3_sse.GenerateSSES3Key
	CreateSSES3EncryptedReader           = s3_sse.CreateSSES3EncryptedReader
	CreateSSES3DecryptedReader           = s3_sse.CreateSSES3DecryptedReader
	CreateSSES3EncryptedReaderWithBaseIV = s3_sse.CreateSSES3EncryptedReaderWithBaseIV
	SerializeSSES3Metadata               = s3_sse.SerializeSSES3Metadata
	DeserializeSSES3Metadata             = s3_sse.DeserializeSSES3Metadata
	GetSSES3IV                           = s3_sse.GetSSES3IV
	NewSSES3KeyManager                   = s3_sse.NewSSES3KeyManager
	GetSSES3KeyManager                   = s3_sse.GetSSES3KeyManager
	InitializeGlobalSSES3KeyManager      = s3_sse.InitializeGlobalSSES3KeyManager

	// SSE-KMS
	CreateSSEKMSEncryptedReaderWithBucketKey       = s3_sse.CreateSSEKMSEncryptedReaderWithBucketKey
	CreateSSEKMSEncryptedReaderWithBaseIVAndOffset = s3_sse.CreateSSEKMSEncryptedReaderWithBaseIVAndOffset
	CreateSSEKMSDecryptedReader                    = s3_sse.CreateSSEKMSDecryptedReader
	SerializeSSEKMSMetadata                        = s3_sse.SerializeSSEKMSMetadata
	DeserializeSSEKMSMetadata                      = s3_sse.DeserializeSSEKMSMetadata
	NewBucketKMSCache                              = s3_sse.NewBucketKMSCache
	generateKMSDataKey                             = s3_sse.GenerateKMSDataKey
	clearKMSDataKey                                = s3_sse.ClearKMSDataKey
	validateKMSEncryptionContext                   = s3_sse.ValidateKMSEncryptionContext

	// SSE-C chunk metadata
	SerializeSSECMetadata   = s3_sse.SerializeSSECMetadata
	DeserializeSSECMetadata = s3_sse.DeserializeSSECMetadata

	// Validation and key commitments
	ComputeKeyCommitment    = s3_sse.ComputeKeyCommitment
	VerifyKeyCommitment     = s3_sse.VerifyKeyCommitment
	SetRequireKeyCommitment = s3_sse.SetRequireKeyCommitment
	ValidateIV              = s3_sse.ValidateIV
	ValidateSSEKMSKey       = s3_sse.ValidateSSEKMSKey
	ValidateSSES3Key        = s3_sse.ValidateSSES3Key
	isValidKMSKeyID         = s3_sse.IsValidKMSKeyID
	calculateIVWithOffset   = s3_sse.CalculateIVWithOffset
)
