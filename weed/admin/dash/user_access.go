package dash

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
)

// AccessLeft is a source of access of a user that a change of the user's own
// permissions does not touch.
type AccessLeft struct {
	Source  string   `json:"source"`
	Actions []string `json:"actions"`
	Buckets []string `json:"buckets"` // "*" stands for all
}

// userPolicy is a policy that applies to a user, with no statement if its
// document is missing.
type userPolicy struct {
	name, group string
	inline      bool
	statements  []policy_engine.PolicyStatement
}

func (p userPolicy) source() string {
	source := "policy " + p.name
	if p.inline {
		source = "inline " + source
	}
	if p.group != "" {
		source += " of group " + p.group
	}
	return source
}

// groupsOfUser returns the groups with the user as a member, sorted by name.
func (s *AdminServer) groupsOfUser(ctx context.Context, username string) ([]*iam_pb.Group, error) {
	names, err := s.credentialManager.ListGroups(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list groups: %w", err)
	}
	var groups []*iam_pb.Group
	for _, name := range slices.Sorted(slices.Values(names)) {
		g, err := s.credentialManager.GetGroup(ctx, name)
		if err != nil {
			return nil, fmt.Errorf("failed to get group %s: %w", name, err)
		}
		if slices.Contains(g.Members, username) {
			groups = append(groups, g)
		}
	}
	return groups, nil
}

// policiesOfUser returns every policy that applies to the user. With an error
// it has those that could be read.
func (s *AdminServer) policiesOfUser(ctx context.Context, identity *iam_pb.Identity, groups []*iam_pb.Group) (policies []userPolicy, err error) {
	managed, err := s.credentialManager.GetPolicies(ctx)
	if err != nil {
		err = fmt.Errorf("read the policies: %w", err)
	}
	add := func(group string, attached []string, inline map[string]policy_engine.PolicyDocument) {
		for _, name := range attached {
			policies = append(policies, userPolicy{name: name, group: group, statements: managed[name].Statement})
		}
		for _, name := range slices.Sorted(maps.Keys(inline)) {
			policies = append(policies, userPolicy{name: name, group: group, inline: true, statements: inline[name].Statement})
		}
	}
	inline, readErr := s.credentialManager.ReadUserInlinePolicies(ctx, identity.Name)
	if readErr != nil {
		err = fmt.Errorf("read the inline policies of %s: %w", identity.Name, readErr)
	}
	add("", identity.PolicyNames, inline)
	for _, g := range groups {
		if g.Disabled {
			continue
		}
		if inline, readErr = s.credentialManager.ReadGroupInlinePolicies(ctx, g.Name); readErr != nil {
			err = fmt.Errorf("read the inline policies of group %s: %w", g.Name, readErr)
		}
		add(g.Name, g.PolicyNames, inline)
	}
	return policies, err
}

// accessLeft tells what still gives the user access to what the actions in
// before named and those it has now no longer do. Deny statements and conditions
// are not looked at, nor are the policies of buckets.
func (s *AdminServer) accessLeft(ctx context.Context, identity *iam_pb.Identity, before []string) ([]AccessLeft, error) {
	targets := removedTargets(before, identity.Actions)
	if len(targets) == 0 {
		return nil, nil
	}
	groups, err := s.groupsOfUser(ctx, identity.Name)
	if err != nil {
		return nil, err
	}
	policies, err := s.policiesOfUser(ctx, identity, groups)

	var left []AccessLeft
	add := func(source string, actionsOn func(target accessTarget) []string) {
		found := AccessLeft{Source: source}
		for _, target := range targets {
			actions := actionsOn(target)
			if len(actions) == 0 {
				continue
			}
			found.Buckets = appendNew(found.Buckets, target.label())
			found.Actions = appendNew(found.Actions, actions...)
		}
		if len(found.Buckets) > 0 {
			left = append(left, found)
		}
	}
	for _, action := range identity.Actions {
		if len(policies) > 0 && !countsBesidePolicies(action) {
			continue
		}
		granted := parseUserAction(action)
		add("permission "+action, func(target accessTarget) []string {
			// What is for the same buckets or a part of them was chosen in this change.
			if granted.within(target) || !granted.covers(target) {
				return nil
			}
			return []string{action}
		})
	}
	for _, policy := range policies {
		add(policy.source(), func(target accessTarget) (actions []string) {
			for _, statement := range policy.statements {
				actions = append(actions, allowedActions(statement, target)...)
			}
			return actions
		})
	}
	return left, err
}

func appendNew(list []string, values ...string) []string {
	for _, value := range values {
		if !slices.Contains(list, value) {
			list = append(list, value)
		}
	}
	return list
}

// countsBesidePolicies reports whether an action of a user that has policies
// is looked at: for S3, the gateway then only takes Admin for all buckets.
func countsBesidePolicies(action string) bool {
	return action == s3_constants.ACTION_ADMIN || parseUserAction(action).service != "s3"
}

// accessTarget is a bucket of a service, those that a pattern names, or all of
// them without a bucket.
type accessTarget struct {
	service, bucket string
}

func (t accessTarget) label() string {
	if t.bucket == "" {
		return "*"
	}
	return t.bucket
}

// userAction is an action of an identity such as "Read", "Write:bucket/prefix"
// or "s3tables:GetTable:bucket".
type userAction struct {
	service, resource string
	everyService      bool
	allOfS3           bool
	bucket            string // can be a pattern, and is empty for all of them
}

func parseUserAction(action string) userAction {
	parsed := userAction{service: "s3"}
	operation, resource, _ := strings.Cut(action, ":")
	switch operation {
	case "s3", "s3tables", "s3vectors", "iam", "sts":
		parsed.service = operation
		operation, resource, _ = strings.Cut(resource, ":")
		parsed.allOfS3 = parsed.service == "s3" && operation == "*"
	case "*", s3_constants.ACTION_ADMIN:
		parsed.everyService = true
	}
	parsed.resource = resource
	path := resource
	if strings.HasPrefix(path, "arn:") {
		var service string
		service, path = splitResourceARN(path)
		path = trimResourceType(service, path)
	}
	if bucket, _, _ := strings.Cut(path, "/"); strings.Trim(bucket, "*") != "" {
		parsed.bucket = bucket
	}
	return parsed
}

// within reports whether the action is for no bucket that the target does not have.
func (a userAction) within(target accessTarget) bool {
	if target.bucket == "" || a.bucket == "" {
		return target.bucket == ""
	}
	// Only a wildcard of the target matches what a * of the action stands for:
	// nothing, or more than a bucket name can hold.
	for _, text := range []string{"", strings.Repeat("\x00", 64)} {
		if !wildcard.MatchesWildcard(target.bucket, strings.ReplaceAll(a.bucket, "*", text)) {
			return false
		}
	}
	return true
}

func (a userAction) covers(target accessTarget) bool {
	// S3 Tables and S3 Vectors take s3:* without a resource for their own.
	everyService := a.everyService || a.allOfS3 && a.resource == ""
	return (everyService || a.service == target.service) && (a.resource == "" || resourceCovers(a.resource, target))
}

// removedTargets returns what an action in before gives access to, if after
// does not have that action.
func removedTargets(before, after []string) (targets []accessTarget) {
	for _, action := range before {
		if slices.Contains(after, action) {
			continue
		}
		parsed := parseUserAction(action)
		services := []string{parsed.service}
		if parsed.everyService || parsed.allOfS3 && parsed.resource == "" {
			services = []string{"s3", "s3tables", "s3vectors"}
		}
		for _, service := range services {
			target := accessTarget{service: service, bucket: parsed.bucket}
			if service != "iam" && service != "sts" && !slices.Contains(targets, target) {
				targets = append(targets, target)
			}
		}
	}
	return targets
}

// allowedActions returns the actions that the statement allows on any part of the target.
func allowedActions(statement policy_engine.PolicyStatement, target accessTarget) (actions []string) {
	if statement.Effect != policy_engine.PolicyEffectAllow {
		return nil
	}
	covered := statement.NotResource != nil || slices.ContainsFunc(statement.Resource.Strings(), func(resource string) bool {
		return resourceCovers(resource, target)
	})
	if !covered {
		return nil
	}
	for _, action := range statement.Action.Strings() {
		service, operation, found := strings.Cut(action, ":")
		if found && strings.EqualFold(operation, "ListAllMyBuckets") {
			continue
		}
		if (found || strings.Contains(action, "*")) && wildcard.MatchesWildcard(strings.ToLower(service), target.service) {
			actions = append(actions, action)
		}
	}
	return actions
}

var policyVariable = regexp.MustCompile(`\$\{[^}]*\}`)

// splitResourceARN returns the service and the path of an ARN, where a wildcard
// stands for all that it has swallowed.
func splitResourceARN(resource string) (service, path string) {
	parts := strings.SplitN(resource, ":", 6)
	if len(parts) < 6 {
		if strings.Contains(resource, "*") {
			return "*", "*"
		}
		return "", ""
	}
	return parts[2], parts[5]
}

// trimResourceType leaves the path of a resource from its bucket on. An S3 ARN
// starts with that, the others name the type first.
func trimResourceType(service, path string) string {
	if service == "s3tables" || service == "s3vectors" {
		return strings.TrimPrefix(path, "bucket/")
	}
	return path
}

// resourceCovers reports whether the resource has anything of the target.
func resourceCovers(resource string, target accessTarget) bool {
	path := policyVariable.ReplaceAllString(resource, "*")
	if strings.HasPrefix(path, "arn:") {
		var service string
		service, path = splitResourceARN(path)
		if !wildcard.MatchesWildcard(service, target.service) {
			return false
		}
		path = trimResourceType(target.service, path)
	}
	if path == "" || target.bucket == "" {
		return path != ""
	}
	return patternsMeet(path, target.bucket) || patternsMeet(path, target.bucket+"/*")
}

// patternsMeet reports whether there is a text that both patterns match.
func patternsMeet(a, b string) bool {
	// met[j] is whether the first i bytes of a and the first j of b match the same text.
	met := make([]bool, len(b)+1)
	met[0] = true
	for i := 0; ; i++ {
		next := make([]bool, len(b)+1)
		for j := range met {
			if !met[j] {
				continue
			}
			star := i < len(a) && a[i] == '*' || j < len(b) && b[j] == '*'
			if star && j < len(b) {
				met[j+1] = true
			}
			if star && i < len(a) {
				next[j] = true
			}
			if i < len(a) && j < len(b) && (a[i] == b[j] || a[i] == '?' || b[j] == '?') {
				next[j+1] = true
			}
		}
		if i == len(a) {
			return met[len(b)]
		}
		met = next
	}
}

// setAccessLeft runs once the change is stored, so its error is only told.
func (s *AdminServer) setAccessLeft(ctx context.Context, user *ObjectStoreUser, identity *iam_pb.Identity, before []string) {
	var err error
	if user.AccessLeft, err = s.accessLeft(ctx, identity, before); err != nil {
		glog.Warningf("what else gives %s access: %v", identity.Name, err)
		user.AccessLeftError = err.Error()
	}
}
