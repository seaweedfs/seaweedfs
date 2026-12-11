package filer

import (
	"bytes"
	"testing"

	. "github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"

	"github.com/stretchr/testify/assert"
)

func TestS3Conf(t *testing.T) {
	s3Conf := &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{
			{
				Name: "some_name",
				Credentials: []*iam_pb.Credential{
					{
						AccessKey: "some_access_key1",
						SecretKey: "some_secret_key1",
					},
				},
				Actions: []string{
					ACTION_ADMIN,
					ACTION_READ,
					ACTION_WRITE,
				},
			},
			{
				Name: "some_read_only_user",
				Credentials: []*iam_pb.Credential{
					{
						AccessKey: "some_access_key2",
						SecretKey: "some_secret_key2",
					},
				},
				Actions: []string{
					ACTION_READ,
					ACTION_TAGGING,
					ACTION_LIST,
				},
			},
		},
	}
	var buf bytes.Buffer
	err := ProtoToText(&buf, s3Conf)
	assert.Equal(t, err, nil)
	s3ConfSaved := &iam_pb.S3ApiConfiguration{}
	err = ParseS3ConfigurationFromBytes(buf.Bytes(), s3ConfSaved)
	assert.Equal(t, err, nil)

	assert.Equal(t, "some_name", s3ConfSaved.Identities[0].Name)
	assert.Equal(t, "some_read_only_user", s3ConfSaved.Identities[1].Name)
	assert.Equal(t, "some_access_key1", s3ConfSaved.Identities[0].Credentials[0].AccessKey)
	assert.Equal(t, "some_secret_key2", s3ConfSaved.Identities[1].Credentials[0].SecretKey)
}

func TestCheckDuplicateAccessKey(t *testing.T) {
	var tests = []struct {
		s3cfg *iam_pb.S3ApiConfiguration
		err   string
	}{
		{
			&iam_pb.S3ApiConfiguration{
				Identities: []*iam_pb.Identity{
					{
						Name: "some_name",
						Credentials: []*iam_pb.Credential{
							{
								AccessKey: "some_access_key1",
								SecretKey: "some_secret_key1",
							},
						},
						Actions: []string{
							ACTION_ADMIN,
							ACTION_READ,
							ACTION_WRITE,
						},
					},
					{
						Name: "some_read_only_user",
						Credentials: []*iam_pb.Credential{
							{
								AccessKey: "some_access_key2",
								SecretKey: "some_secret_key2",
							},
						},
						Actions: []string{
							ACTION_READ,
							ACTION_TAGGING,
							ACTION_LIST,
						},
					},
				},
			},
			"",
		},
		{
			&iam_pb.S3ApiConfiguration{
				Identities: []*iam_pb.Identity{
					{
						Name: "some_name",
						Credentials: []*iam_pb.Credential{
							{
								AccessKey: "some_access_key1",
								SecretKey: "some_secret_key1",
							},
						},
						Actions: []string{
							ACTION_ADMIN,
							ACTION_READ,
							ACTION_WRITE,
						},
					},
					{
						Name: "some_name",
						Credentials: []*iam_pb.Credential{
							{
								AccessKey: "some_access_key1",
								SecretKey: "some_secret_key1",
							},
						},
						Actions: []string{
							ACTION_READ,
							ACTION_TAGGING,
							ACTION_LIST,
						},
					},
				},
			},
			"",
		},
		{
			&iam_pb.S3ApiConfiguration{
				Identities: []*iam_pb.Identity{
					{
						Name: "some_name",
						Credentials: []*iam_pb.Credential{
							{
								AccessKey: "some_access_key1",
								SecretKey: "some_secret_key1",
							},
						},
						Actions: []string{
							ACTION_ADMIN,
							ACTION_READ,
							ACTION_WRITE,
						},
					},
					{
						Name: "some_read_only_user",
						Credentials: []*iam_pb.Credential{
							{
								AccessKey: "some_access_key1",
								SecretKey: "some_secret_key1",
							},
						},
						Actions: []string{
							ACTION_READ,
							ACTION_TAGGING,
							ACTION_LIST,
						},
					},
				},
			},
			"duplicate accessKey[some_access_key1], already configured in user[some_name]",
		},
	}
	for i, test := range tests {
		err := CheckDuplicateAccessKey(test.s3cfg)
		var errString string
		if err == nil {
			errString = ""
		} else {
			errString = err.Error()
		}
		if errString != test.err {
			t.Errorf("[%d]: got: %s expected: %s", i, errString, test.err)
		}
	}
}

func TestParseErrorKeepsTheContentOut(t *testing.T) {
	for content, want := range map[string]string{
		`{"kms": {"providers": {"local": {"keys": [{"key_material": fa0102030405060708090a0b0c0d0e0f}]}}}}`:      "invalid configuration at line 1, column 62",
		`{"kms": {"providers": {"local": {"keys": [{"key_material": "\ud800fa0102030405"}]}}}}`:                  "invalid configuration at line 1, column 60",
		`{"identities": [{"name": "a", "credentials": [{"accessKey": "AK", "secretKey": 102030405060708090}]}]}`: "invalid configuration at line 1, column 80: invalid value for string field secretKey",
		`{"identities": [{"name": "a", "credentials": [{"secretKey": 102030405060708090`:                         "invalid configuration: unexpected end of input",
		`{"identities": [{"name": "a", "credentials": [{"secretKey": "c2VjcmV0`:                                  "invalid configuration: unexpected end of input",
		`{"identities": "c2VjcmV0"}`:               "invalid configuration at line 1, column 16",
		`"c2VjcmV0"`:                               "invalid configuration at line 1, column 1",
		`{"identities": [{"name": "\ud800"}]}`:     "invalid configuration at line 1, column 26",
		`{"identities": [{"name": 5, "actions": [`: "invalid configuration: unexpected end of input",
		`{"identities": [{"name": "a"}]}"`:         "invalid configuration at line 1, column 32",
		`{"é": nul#`:                               "invalid configuration at line 1, column 10",
		"{}\n  \"x":                                "invalid configuration at line 2, column 3",
		"{\"a\": 1} \t\r\n\"x":                     "invalid configuration at line 2, column 1",
		" \n":                                      "invalid configuration: unexpected end of input",
	} {
		err := ParseS3ConfigurationFromBytes([]byte(content), &iam_pb.S3ApiConfiguration{})
		if err == nil || err.Error() != want {
			t.Errorf("%q: got %v, want %s", content, err, want)
		}
	}

	err := ParseS3ConfigurationFromBytes([]byte(`{"global": {"enabled": "yes"}}`), &s3_pb.S3CircuitBreakerConfig{})
	if want := "invalid configuration at line 1, column 24: invalid value for bool field enabled"; err == nil || err.Error() != want {
		t.Errorf("circuit breaker: got %v, want %s", err, want)
	}
}
