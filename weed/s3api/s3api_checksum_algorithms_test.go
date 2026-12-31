package s3api

import (
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// Each algorithm by the names that AWS has for it in headers and XML, with the
// checksums that the AWS SDKs compute of nothing, of "123456789" and of 5000
// times "a", which is more than one block for all of them.
func TestChecksumAlgorithms(t *testing.T) {
	for _, tc := range []struct {
		name                string
		alg                 ChecksumAlgorithm
		empty, digits, long string
	}{
		{"CRC32", ChecksumAlgorithmCRC32, "AAAAAA==", "y/Q5Jg==", "TPRZdg=="},
		{"CRC32C", ChecksumAlgorithmCRC32C, "AAAAAA==", "4waSgw==", "xc+iiQ=="},
		{"CRC64NVME", ChecksumAlgorithmCRC64NVMe, "AAAAAAAAAAA=", "rosUhgp5mIg=", "iKK8Fko481s="},
		{"SHA1", ChecksumAlgorithmSHA1, "2jmj7l5rSw0yVb/vlWAYkK/YBwk=", "98O8HYCOBHMq32eZZczDTKeuNEE=", "aqm/ffIkLvhnVYWEwCFgAjqW8vk="},
		{"SHA256", ChecksumAlgorithmSHA256, "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=", "FeKw08M4keuw8e9gnsQZQgwg4yDOlMZfvIwzEkSOsiU=", "xSbGIiBE2rVnTenErH9FZuu15Ni/nY6jTJzIp8w8hpw="},
		{"SHA512", ChecksumAlgorithmSHA512, "z4PhNX7vuL3xVChQ1m2AB9Yg5AULVxXcg/SpIdNs6c5H0NE8XYXysP+DGNKHfuwvY7kxvUdBeoGlODJ6+SfaPg==", "2eZ2LdHI6vbWGzxhkvxAjU1tXxF20MKRabwk5xw/J0rSf81YEbMT1oH35V7ALXPUmclUVba1u1A6z1dPuo/+hQ==", "CnbBkHQCIsSuUrUl/0BV4GVDwizRYX80IRN0K+/kqOo+UOHlSR6bz8sluvBBc0/x9WdSB7bX/H+cM02wfo5IwA=="},
		{"MD5", ChecksumAlgorithmMD5, "1B2M2Y8AsgTpgAmY7PhCfg==", "JfnnlDI7RTiF9RgfG2JNCw==", "eqp97HCfpPqC83Rqv9gL2w=="},
		{"XXHASH64", ChecksumAlgorithmXXHASH64, "70bbN1HY6Zk=", "jLhB20DmroM=", "srZ5Q9SAPNY="},
		{"XXHASH3", ChecksumAlgorithmXXHASH3, "LQaABTjTlMI=", "ctyxi2ehff8=", "hrq2rKXY9ek="},
		{"XXHASH128", ChecksumAlgorithmXXHASH128, "maoG0wFHmNhgAcMkRo1Jfw==", "MxGUd+3l3NXpcWQnaB1YYA==", "f3B+GNH0fkuGuraspdj16Q=="},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for data, want := range map[string]string{"": tc.empty, "123456789": tc.digits, strings.Repeat("a", 5000): tc.long} {
				writer := getCheckSumWriter(tc.alg)
				_, err := io.CopyBuffer(struct{ io.Writer }{writer}, struct{ io.Reader }{strings.NewReader(data)}, make([]byte, 7))
				require.NoError(t, err)
				require.Equal(t, want, base64.StdEncoding.EncodeToString(writer.Sum(nil)), "%d bytes", len(data))
				require.Len(t, writer.Sum(nil), writer.Size())
			}

			lower := "x-amz-checksum-" + strings.ToLower(tc.name)
			header := http.CanonicalHeaderKey(lower)
			require.Equal(t, lower, tc.alg.String())
			require.Equal(t, tc.alg, checksumAlgorithmFromHeaderName(header))
			require.Equal(t, tc.name, checksumAlgorithmNameFromHeaderName(header))
			for name, value := range map[string]string{
				s3_constants.AmzSdkChecksumAlgorithm: tc.name,
				s3_constants.AmzChecksumAlgorithm:    tc.name,
				s3_constants.AmzTrailer:              lower,
				header:                               tc.digits,
			} {
				r := httptest.NewRequest(http.MethodPut, "/b/k", nil)
				r.Header.Set(name, value)
				alg, got, code := detectRequestedChecksumAlgorithm(r)
				require.Equal(t, s3err.ErrNone, code, name)
				require.Equal(t, tc.alg, alg, name)
				require.Equal(t, header, got, name)
			}
			trailer, err := extractChecksumAlgorithm(lower)
			require.NoError(t, err)
			require.Equal(t, tc.alg, trailer)

			var result ChecksumResult
			result.SetChecksum(header, tc.digits)
			require.Equal(t, tc.digits, result.GetChecksum(header))
			require.Contains(t, string(s3err.EncodeXMLResponse(result)), "<ChecksumResult><Checksum"+tc.name+">"+tc.digits+"</Checksum"+tc.name+"></ChecksumResult>")

			checksumType, err := resolveMultipartChecksumType(tc.alg, "")
			require.NoError(t, err)
			_, fullErr := resolveMultipartChecksumType(tc.alg, s3_constants.ChecksumTypeFullObject)
			crc := strings.HasPrefix(tc.name, "CRC")
			require.Equal(t, crc, fullErr == nil, "only a CRC can be put together from those of the parts")
			if tc.name == "CRC64NVME" {
				require.Equal(t, s3_constants.ChecksumTypeFullObject, checksumType)
			} else {
				require.Equal(t, s3_constants.ChecksumTypeComposite, checksumType)
			}
		})
	}
}
