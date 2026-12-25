package s3api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// postTagAction issues a form-encoded IAM request via the test router.
func postTagAction(t *testing.T, api *EmbeddedIamApiForTest, form url.Values) *httptest.ResponseRecorder {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
	require.NoError(t, err)
	req.PostForm = form
	req.Form = form
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	r := mux.NewRouter().SkipClean(true)
	r.Path("/").Methods(http.MethodPost).HandlerFunc(api.DoActions)
	r.ServeHTTP(rr, req)
	return rr
}

func findIdentity(cfg *iam_pb.S3ApiConfiguration, name string) *iam_pb.Identity {
	for _, ident := range cfg.Identities {
		if ident.Name == name {
			return ident
		}
	}
	return nil
}

func TestEmbeddedIamTagUser(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	api.mockConfig = &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "alice"}},
	}

	params := &iam.TagUserInput{
		UserName: aws.String("alice"),
		Tags: []*iam.Tag{
			{Key: aws.String("env"), Value: aws.String("prod")},
			{Key: aws.String("team"), Value: aws.String("storage")},
		},
	}
	req, _ := iam.New(session.New()).TagUserRequest(params)
	require.NoError(t, req.Build())

	out := iamTagUserResponse{}
	rr, err := executeEmbeddedIamRequest(api, req.HTTPRequest, &out)
	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, rr.Code)

	ident := findIdentity(api.mockConfig, "alice")
	require.NotNil(t, ident)
	require.Len(t, ident.Tags, 2)
	assert.Equal(t, "env", ident.Tags[0].Key)
	assert.Equal(t, "prod", ident.Tags[0].Value)
	assert.Equal(t, "team", ident.Tags[1].Key)
	assert.Equal(t, "storage", ident.Tags[1].Value)
}

func TestEmbeddedIamListUserTags(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	api.mockConfig = &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{
			{
				Name: "bob",
				Tags: []*iam_pb.UserTag{
					{Key: "env", Value: "stage"},
					{Key: "owner", Value: "bob"},
				},
			},
		},
	}

	params := &iam.ListUserTagsInput{UserName: aws.String("bob")}
	req, _ := iam.New(session.New()).ListUserTagsRequest(params)
	require.NoError(t, req.Build())

	out := iamListUserTagsResponse{}
	rr, err := executeEmbeddedIamRequest(api, req.HTTPRequest, &out)
	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, rr.Code)

	require.Len(t, out.ListUserTagsResult.Tags, 2)
	assert.Equal(t, "env", out.ListUserTagsResult.Tags[0].Key)
	assert.Equal(t, "stage", out.ListUserTagsResult.Tags[0].Value)
	assert.False(t, out.ListUserTagsResult.IsTruncated)
}

func TestEmbeddedIamUntagUser(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	api.mockConfig = &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{
			{
				Name: "carol",
				Tags: []*iam_pb.UserTag{
					{Key: "env", Value: "prod"},
					{Key: "team", Value: "storage"},
					{Key: "owner", Value: "carol"},
				},
			},
		},
	}

	params := &iam.UntagUserInput{
		UserName: aws.String("carol"),
		TagKeys:  []*string{aws.String("team"), aws.String("missing")},
	}
	req, _ := iam.New(session.New()).UntagUserRequest(params)
	require.NoError(t, req.Build())

	rr, err := executeEmbeddedIamRequest(api, req.HTTPRequest, nil)
	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, rr.Code)

	ident := findIdentity(api.mockConfig, "carol")
	require.NotNil(t, ident)
	require.Len(t, ident.Tags, 2)
	keys := []string{ident.Tags[0].Key, ident.Tags[1].Key}
	assert.ElementsMatch(t, []string{"env", "owner"}, keys)
}

func TestEmbeddedIamTagUserInvalidKeyLength(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	api.mockConfig = &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "dave"}},
	}

	longKey := strings.Repeat("k", MaxUserTagKeyLength+1)
	params := &iam.TagUserInput{
		UserName: aws.String("dave"),
		Tags:     []*iam.Tag{{Key: aws.String(longKey), Value: aws.String("v")}},
	}
	req, _ := iam.New(session.New()).TagUserRequest(params)
	require.NoError(t, req.Build())

	rr, err := executeEmbeddedIamRequest(api, req.HTTPRequest, nil)
	assert.NoError(t, err)
	assert.NotEqual(t, http.StatusOK, rr.Code)
	code, _ := extractEmbeddedIamErrorCodeAndMessage(rr)
	assert.Equal(t, "ValidationError", code)
}

func TestEmbeddedIamUserTagLimitsCountCharacters(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	api.mockConfig = &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "dave"}},
	}
	key, value := strings.Repeat("é", MaxUserTagKeyLength), strings.Repeat("中", MaxUserTagValueLength)
	tag := func(key, value string) int {
		return postTagAction(t, api, url.Values{
			"Action": {"TagUser"}, "UserName": {"dave"}, "Tags.member.1.Key": {key}, "Tags.member.1.Value": {value},
		}).Code
	}

	assert.Equal(t, http.StatusOK, tag(key, value))
	require.Len(t, findIdentity(api.mockConfig, "dave").Tags, 1)
	assert.Equal(t, http.StatusBadRequest, tag(key+"é", value))
	assert.Equal(t, http.StatusBadRequest, tag(key, value+"中"))

	rr := postTagAction(t, api, url.Values{"Action": {"UntagUser"}, "UserName": {"dave"}, "TagKeys.member.1": {key}})
	assert.Equal(t, http.StatusOK, rr.Code)
	assert.Empty(t, findIdentity(api.mockConfig, "dave").Tags)
}

func TestEmbeddedIamTagUserReplacesDuplicate(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	api.mockConfig = &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{
			{
				Name: "eve",
				Tags: []*iam_pb.UserTag{{Key: "env", Value: "stage"}},
			},
		},
	}

	params := &iam.TagUserInput{
		UserName: aws.String("eve"),
		Tags:     []*iam.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	}
	req, _ := iam.New(session.New()).TagUserRequest(params)
	require.NoError(t, req.Build())

	rr, err := executeEmbeddedIamRequest(api, req.HTTPRequest, nil)
	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, rr.Code)

	ident := findIdentity(api.mockConfig, "eve")
	require.NotNil(t, ident)
	require.Len(t, ident.Tags, 1)
	assert.Equal(t, "env", ident.Tags[0].Key)
	assert.Equal(t, "prod", ident.Tags[0].Value)
}

func TestEmbeddedIamTagUserLimitExceeded(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	existing := make([]*iam_pb.UserTag, 0, MaxUserTags)
	for i := 0; i < MaxUserTags; i++ {
		existing = append(existing, &iam_pb.UserTag{Key: fmt.Sprintf("k%02d", i), Value: "v"})
	}
	api.mockConfig = &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "frank", Tags: existing}},
	}

	form := url.Values{}
	form.Set("Action", "TagUser")
	form.Set("UserName", "frank")
	form.Set("Tags.member.1.Key", "extra")
	form.Set("Tags.member.1.Value", "v")
	rr := postTagAction(t, api, form)

	assert.Equal(t, http.StatusConflict, rr.Code)
	code, _ := extractEmbeddedIamErrorCodeAndMessage(rr)
	assert.Equal(t, iam.ErrCodeLimitExceededException, code)

	ident := findIdentity(api.mockConfig, "frank")
	require.NotNil(t, ident)
	assert.Len(t, ident.Tags, MaxUserTags)
}

func TestEmbeddedIamUntagUserNoOpForMissingKey(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	api.mockConfig = &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{
			{
				Name: "grace",
				Tags: []*iam_pb.UserTag{{Key: "env", Value: "prod"}},
			},
		},
	}

	form := url.Values{}
	form.Set("Action", "UntagUser")
	form.Set("UserName", "grace")
	form.Set("TagKeys.member.1", "missing")
	rr := postTagAction(t, api, form)

	assert.Equal(t, http.StatusOK, rr.Code)
	ident := findIdentity(api.mockConfig, "grace")
	require.NotNil(t, ident)
	require.Len(t, ident.Tags, 1)
	assert.Equal(t, "env", ident.Tags[0].Key)
}

func TestEmbeddedIamTagUserRejectsDuplicateKeyInRequest(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	api.mockConfig = &iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{Name: "henry"}},
	}

	form := url.Values{}
	form.Set("Action", "TagUser")
	form.Set("UserName", "henry")
	form.Set("Tags.member.1.Key", "env")
	form.Set("Tags.member.1.Value", "stage")
	form.Set("Tags.member.2.Key", "env")
	form.Set("Tags.member.2.Value", "prod")
	rr := postTagAction(t, api, form)

	assert.Equal(t, http.StatusBadRequest, rr.Code)
	code, _ := extractEmbeddedIamErrorCodeAndMessage(rr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, code)
}

func TestEmbeddedIamUntagUserRejectsInvalidKeys(t *testing.T) {
	cases := []struct {
		name string
		form func() url.Values
	}{
		{
			name: "no TagKeys entries",
			form: func() url.Values {
				v := url.Values{}
				v.Set("Action", "UntagUser")
				v.Set("UserName", "ivy")
				return v
			},
		},
		{
			name: "empty TagKeys entry",
			form: func() url.Values {
				v := url.Values{}
				v.Set("Action", "UntagUser")
				v.Set("UserName", "ivy")
				v.Set("TagKeys.member.1", "")
				return v
			},
		},
		{
			name: "TagKeys entry over MaxUserTagKeyLength",
			form: func() url.Values {
				v := url.Values{}
				v.Set("Action", "UntagUser")
				v.Set("UserName", "ivy")
				v.Set("TagKeys.member.1", strings.Repeat("k", MaxUserTagKeyLength+1))
				return v
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			api := NewEmbeddedIamApiForTest()
			api.mockConfig = &iam_pb.S3ApiConfiguration{
				Identities: []*iam_pb.Identity{{Name: "ivy"}},
			}
			rr := postTagAction(t, api, tc.form())
			assert.Equal(t, http.StatusBadRequest, rr.Code)
		})
	}
}

func TestEmbeddedIamTagUserNotFound(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	api.mockConfig = &iam_pb.S3ApiConfiguration{}

	params := &iam.TagUserInput{
		UserName: aws.String("ghost"),
		Tags:     []*iam.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	}
	req, _ := iam.New(session.New()).TagUserRequest(params)
	require.NoError(t, req.Build())

	rr, err := executeEmbeddedIamRequest(api, req.HTTPRequest, nil)
	assert.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, rr.Code)
	code, _ := extractEmbeddedIamErrorCodeAndMessage(rr)
	assert.Equal(t, iam.ErrCodeNoSuchEntityException, code)
}

func TestEmbeddedIamCreateUserStoresTags(t *testing.T) {
	api := NewEmbeddedIamApiForTest()
	server := httptest.NewServer(http.HandlerFunc(api.DoActions))
	defer server.Close()
	svc := iam.New(session.Must(session.NewSession(&aws.Config{
		Endpoint: aws.String(server.URL), Region: aws.String("us-east-1"), Credentials: credentials.AnonymousCredentials,
	})))
	tags := []*iam.Tag{
		{Key: aws.String("env"), Value: aws.String("prod")},
		{Key: aws.String("team"), Value: aws.String("storage")},
	}

	created, err := svc.CreateUser(&iam.CreateUserInput{UserName: aws.String("carol"), Tags: tags})
	require.NoError(t, err)
	assert.Equal(t, tags, created.User.Tags)
	got, err := svc.GetUser(&iam.GetUserInput{UserName: aws.String("carol")})
	require.NoError(t, err)
	assert.Equal(t, "carol", *got.User.UserName)
	assert.Equal(t, tags, got.User.Tags)

	_, err = svc.CreateUser(&iam.CreateUserInput{UserName: aws.String("dave"), Tags: []*iam.Tag{tags[0], tags[0]}})
	assert.ErrorContains(t, err, iam.ErrCodeInvalidInputException)
	_, err = svc.GetUser(&iam.GetUserInput{UserName: aws.String("dave")})
	assert.ErrorContains(t, err, iam.ErrCodeNoSuchEntityException)

	_, err = svc.CreateUser(&iam.CreateUserInput{UserName: aws.String("dave")})
	require.NoError(t, err)
	got, err = svc.GetUser(&iam.GetUserInput{UserName: aws.String("dave")})
	require.NoError(t, err)
	assert.Empty(t, got.User.Tags)
}

func TestTagParamsIgnoreNonCanonicalIndexes(t *testing.T) {
	values := url.Values{
		"Tags.member.1.Key": {"env"}, "Tags.member.1.Value": {"dev"},
		"Tags.member.01.Value": {"prod"}, "Tags.member.+1.Value": {"prod"},
		"TagKeys.member.1": {"env"}, "TagKeys.member.01": {"owner"}, "TagKeys.member.+1": {"owner"},
	}
	for i := 0; i < 50; i++ {
		tags, iamErr := parseTagListParams(values)
		require.Nil(t, iamErr)
		require.Len(t, tags, 1)
		assert.Equal(t, "dev", tags[0].Value)
		keys, iamErr := parseTagKeysParams(values)
		require.Nil(t, iamErr)
		assert.Equal(t, []string{"env"}, keys)
	}
}
