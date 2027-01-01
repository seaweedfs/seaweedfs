package s3tables

import (
	"fmt"
	"strings"
	"testing"
)

// Service prefixes are case-insensitive in IAM, so a vector rule in any
// letter case is kept out of the shared policy slot.
func TestValidatePolicyDocumentRejectsVectorServiceInAnyCase(t *testing.T) {
	for _, doc := range []string{
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"S3Vectors:GetIndex","Resource":"*"}]}`,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":["s3tables:*","S3VECTORS:*"],"Resource":"*"}]}`,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:*","Resource":"arn:aws:S3Vectors:r:a:bucket/b"}]}`,
	} {
		if err := validatePolicyDocument(doc); err == nil {
			t.Errorf("vector rule accepted into the shared slot: %s", doc)
		}
	}
}

// An element that a statement does not hold would be dropped, and the rule
// would allow more than its author wrote.
func TestValidatePolicyDocumentRejectsUnknownElements(t *testing.T) {
	const statement = `{"Sid":"s","Effect":"Allow","Principal":"*","Action":"s3tables:GetTable","Resource":"*"%s}`
	for element, want := range map[string]string{
		``: "",
		`,"Condition":{"StringEquals":{"s3tables:namespace":"n"}}`:  "",
		`,"Conditions":{"StringEquals":{"s3tables:namespace":"n"}}`: "Conditions",
		`,"NotPrincipal":"bob"`:                 "NotPrincipal",
		`,"NotAction":"s3tables:DeleteTable"`:   "NotAction",
		`,"NotResource":"arn:aws:s3tables:::t"`: "NotResource",
	} {
		one := fmt.Sprintf(statement, element)
		for _, statements := range []string{one, "[" + one + "]"} {
			err := validatePolicyDocument(`{"Version":"2012-10-17","Id":"i","Statement":` + statements + `}`)
			if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
				t.Errorf("%s: got %v, want an error with %q", statements, err, want)
			}
		}
	}
	twice := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:*","Resource":"*"}],"Statement":[]}`
	if err := validatePolicyDocument(twice); err == nil {
		t.Error("a policy with two Statement elements was accepted")
	}
	if err := validatePolicyDocument(`{"Version":"2012-10-17","Comment":"c","Statement":[]}`); err == nil {
		t.Error("an unknown element of the document was accepted")
	}
}

func TestValidatePolicyDocumentRejectsStatementsThatNeverApply(t *testing.T) {
	for statement, want := range map[string]string{
		`{"Effect":"deny","Principal":"bob","Action":"s3tables:*","Resource":"*"}`:                 "Effect",
		`{"effect":"deny","Effect":"Deny","Principal":"bob","Action":"s3tables:*","Resource":"*"}`: "Effect",
		`{"Principal":"bob","Action":"s3tables:*","Resource":"*"}`:                                 "Effect",
		`{"Effect":"Deny","Action":"s3tables:*","Resource":"*"}`:                                   "Principal",
		`{"Effect":"Deny","Principal":[],"Action":"s3tables:*","Resource":"*"}`:                    "Principal",
		`{"Effect":"Deny","Principal":{"AWS":[]},"Action":"s3tables:*","Resource":"*"}`:            "Principal",
		`{"Effect":"Deny","Principal":{"Service":"x"},"Action":"s3tables:*","Resource":"*"}`:       "Principal",
		`{"Effect":"Deny","Principal":["",1],"Action":"s3tables:*","Resource":"*"}`:                "Principal",
		`{"Effect":"Deny","Principal":"bob","Action":"","Resource":"*"}`:                           "Action",
		`{"Effect":"Deny","Principal":"bob","Action":{"AWS":"s3tables:*"},"Resource":"*"}`:         "Action",
		`{"Effect":"Deny","Principal":{"AWS":["bob"]},"Action":["s3tables:*"]}`:                    "",
		`{"Effect":"Deny","Principal":"bob","Resource":"*"}`:                                       "Action",
		`{"Effect":"Deny","Principal":"bob","Action":[],"Resource":"*"}`:                           "Action",
		`{"Effect":"Deny","Principal":"bob","Action":"s3tables:*"}`:                                "",
	} {
		for _, statements := range []string{statement, "[" + statement + "]"} {
			err := validatePolicyDocument(`{"Statement":` + statements + `}`)
			if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
				t.Errorf("%s: got %v, want an error with %q", statements, err, want)
			}
		}
	}
}
