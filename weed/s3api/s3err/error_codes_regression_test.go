package s3err

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestExistingACLErrorMappingsUnchanged pins the codes the ACL paths already
// return, and the last code before MalformedACLError was appended, so adding
// the new code cannot change what clients receive for them. It uses only codes
// that exist on master and passes there too.
func TestExistingACLErrorMappingsUnchanged(t *testing.T) {
	cases := []struct {
		code   ErrorCode
		s3Code string
		status int
	}{
		{ErrInvalidRequest, "InvalidRequest", http.StatusBadRequest},
		{ErrMalformedXML, "MalformedXML", http.StatusBadRequest},
		{ErrAccessDenied, "AccessDenied", http.StatusForbidden},
		{ErrNotImplemented, "NotImplemented", http.StatusNotImplemented},
		{ErrAccessControlListNotSupported, "AccessControlListNotSupported", http.StatusBadRequest},
		{ErrNoSuchPublicAccessBlockConfiguration, "NoSuchPublicAccessBlockConfiguration", http.StatusNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.s3Code, func(t *testing.T) {
			apiError := GetAPIError(tc.code)
			assert.Equal(t, tc.s3Code, apiError.Code)
			assert.Equal(t, tc.status, apiError.HTTPStatusCode)
		})
	}
}

// TestEveryErrorCodeHasAResponse: writing a code without an entry in the table
// answers with status 0, on which net/http panics.
func TestEveryErrorCodeHasAResponse(t *testing.T) {
	names := declaredErrorCodes(t)
	if len(names) < 100 || names[ErrMalformedCredentialDate] != "ErrMalformedCredentialDate" {
		t.Fatalf("read %d error codes from the source, ErrMalformedCredentialDate as %q", len(names), names[ErrMalformedCredentialDate])
	}
	for i, name := range names {
		if code := ErrorCode(i); code != ErrNone && (GetAPIError(code).HTTPStatusCode < 300 || GetAPIError(code).Code == "") {
			t.Errorf("%s has no response: %+v", name, GetAPIError(code))
		}
	}
}

// declaredErrorCodes lists the names of the ErrorCode constants, each at the
// index of its value.
func declaredErrorCodes(t *testing.T) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "s3api_errors.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, decl := range file.Decls {
		block, ok := decl.(*ast.GenDecl)
		if !ok || block.Tok != token.CONST {
			continue
		}
		var names []string
		for _, spec := range block.Specs {
			names = append(names, spec.(*ast.ValueSpec).Names[0].Name)
		}
		if names[0] == "ErrNone" {
			return names
		}
	}
	t.Fatal("no ErrorCode constants in s3api_errors.go")
	return nil
}
