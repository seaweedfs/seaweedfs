package shell

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const readPolicyForTest = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`

// iamBackupTestServer keeps the policies apart from the configuration, as the
// filer does.
type iamBackupTestServer struct {
	iam_pb.UnimplementedSeaweedIdentityAccessManagementServer
	users    []string
	static   []string // of the config file
	policies map[string]string
}

func (s *iamBackupTestServer) GetConfiguration(context.Context, *iam_pb.GetConfigurationRequest) (*iam_pb.GetConfigurationResponse, error) {
	config := &iam_pb.S3ApiConfiguration{}
	for _, name := range s.users {
		config.Identities = append(config.Identities, &iam_pb.Identity{Name: name, PolicyNames: []string{"read"}})
	}
	for _, name := range s.static {
		config.Identities = append(config.Identities, &iam_pb.Identity{Name: name, IsStatic: true})
	}
	return &iam_pb.GetConfigurationResponse{Configuration: config}, nil
}

func (s *iamBackupTestServer) PutConfiguration(_ context.Context, req *iam_pb.PutConfigurationRequest) (*iam_pb.PutConfigurationResponse, error) {
	s.users = nil
	for _, identity := range req.Configuration.Identities {
		if identity.IsStatic {
			return nil, errors.New("the store has no users of a config file")
		}
		if !slices.Contains(s.static, identity.Name) {
			s.users = append(s.users, identity.Name)
		}
	}
	return &iam_pb.PutConfigurationResponse{}, nil
}

func (s *iamBackupTestServer) ListPolicies(context.Context, *iam_pb.ListPoliciesRequest) (*iam_pb.ListPoliciesResponse, error) {
	resp := &iam_pb.ListPoliciesResponse{}
	for name, content := range s.policies {
		resp.Policies = append(resp.Policies, &iam_pb.Policy{Name: name, Content: content})
	}
	return resp, nil
}

func (s *iamBackupTestServer) PutPolicy(_ context.Context, req *iam_pb.PutPolicyRequest) (*iam_pb.PutPolicyResponse, error) {
	s.policies[req.Name] = req.Content
	return &iam_pb.PutPolicyResponse{}, nil
}

func TestS3IamExportAndImportCarryPolicies(t *testing.T) {
	const read, write = readPolicyForTest, `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*"}}`
	backup := filepath.Join(t.TempDir(), "backup.json")
	source := newUserDeleteTestCommandEnv(t, &iamBackupTestServer{
		users:    []string{"alice"},
		policies: map[string]string{"read": read, "write": write},
	})
	restored := &iamBackupTestServer{
		users:    []string{"bob"},
		policies: map[string]string{"read": "earlier", "other": "kept"},
	}

	var output bytes.Buffer
	require.NoError(t, (&commandS3ConfigShow{}).Do(nil, source, &output))
	assert.Contains(t, output.String(), "Policies: 2\n  read\n  write\n")
	require.NoError(t, (&commandS3IAMExport{}).Do([]string{"-file", backup}, source, &output))
	require.NoError(t, (&commandS3IAMImport{}).Do([]string{"-file", backup, "-apply"}, newUserDeleteTestCommandEnv(t, restored), &output))

	assert.Equal(t, []string{"alice"}, restored.users)
	assert.Equal(t, map[string]string{"read": read, "write": write, "other": "kept"}, restored.policies)
}

func TestS3IamImportNamesTheUsersOfTheConfigFile(t *testing.T) {
	backup := filepath.Join(t.TempDir(), "backup.json")
	source := newUserDeleteTestCommandEnv(t, &iamBackupTestServer{users: []string{"alice", "root"}, static: []string{"admin"}})
	restored := &iamBackupTestServer{static: []string{"root", "root", "other"}}

	var output bytes.Buffer
	require.NoError(t, (&commandS3IAMExport{}).Do([]string{"-file", backup}, source, &output))
	require.NoError(t, (&commandS3IAMImport{}).Do([]string{"-file", backup, "-apply"}, newUserDeleteTestCommandEnv(t, restored), &output))

	assert.Equal(t, []string{"alice", "admin"}, restored.users)
	assert.Contains(t, output.String(), "Users:            2\n")
	assert.Contains(t, output.String(), "Not imported, in the config file of the filer: root\n")
}

func TestS3IamImportWritesNothingWhenAPolicyIsInvalid(t *testing.T) {
	for _, broken := range []string{`{`, `null`, `{"Version":"2012-10-17","Statement":[]}`,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*","Conditions":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}}]}`} {
		backup := filepath.Join(t.TempDir(), "backup.json")
		content, err := json.Marshal(map[string]any{
			"identities": []map[string]string{{"name": "alice"}},
			"policies":   []map[string]string{{"name": "read", "content": readPolicyForTest}, {"name": "broken", "content": broken}},
		})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(backup, content, 0600))
		restored := &iamBackupTestServer{
			users:    []string{"bob"},
			policies: map[string]string{"read": "earlier"},
		}

		var output bytes.Buffer
		err = (&commandS3IAMImport{}).Do([]string{"-file", backup, "-apply"}, newUserDeleteTestCommandEnv(t, restored), &output)

		require.ErrorContains(t, err, "policy broken", broken)
		assert.Equal(t, []string{"bob"}, restored.users, broken)
		assert.Equal(t, map[string]string{"read": "earlier"}, restored.policies, broken)
	}
}
