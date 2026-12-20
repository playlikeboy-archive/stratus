package ssm

import (
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
)

var (
	nameChars  = regexp.MustCompile(`^[a-zA-Z0-9_.\-/]+$`)
	labelChars = regexp.MustCompile(`^[a-zA-Z0-9_.\-]+$`)
	imageValue = regexp.MustCompile(`^ami-[0-9a-f]{8}([0-9a-f]{9})?$`)
)

type tagKV struct {
	Key   string
	Value string
}

type putParameterInput struct {
	Name           string
	Description    *string
	Value          string
	Type           string
	KeyId          string
	Overwrite      bool
	AllowedPattern *string
	Tags           []tagKV
	Tier           string
	Policies       string
	DataType       string
}

func checkName(name string) error {
	if len(name) > maxNameLength {
		return errConstraint("name", "Member must have length less than or equal to 1011")
	}
	if !nameChars.MatchString(name) {
		return errValidation("Parameter name: can't contain characters other than a-zA-Z0-9_.-/ (letters, numbers, period, hyphen, underscore and forward slash).")
	}
	trimmed := strings.TrimPrefix(name, "/")
	if lower := strings.ToLower(trimmed); strings.HasPrefix(lower, "aws") || strings.HasPrefix(lower, "ssm") {
		return errValidation(`Parameter name: can't be prefixed with "ssm" or "aws" (case-insensitive).`)
	}
	parts := strings.Split(trimmed, "/")
	if slices.Contains(parts, "") {
		return errValidation("Parameter name: can't be empty, start with two slashes, or end with a slash.")
	}
	if len(parts) > maxHierarchyLevels {
		return apiError("HierarchyLevelLimitExceededException",
			"A hierarchy can have a maximum of 15 levels. For more information, see Requirements and constraints for parameter names in the AWS Systems Manager User Guide.")
	}
	return nil
}

func (s *Service) putParameter(in putParameterInput) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.put(in)
}

func (s *Service) put(in putParameterInput) (any, error) {
	if in.Name == "" {
		return nil, errConstraint("name", "Member must have length greater than or equal to 1")
	}
	if err := checkName(in.Name); err != nil {
		return nil, err
	}
	if in.Value == "" {
		return nil, errConstraint("value", "Member must have length greater than or equal to 1")
	}
	if in.Description != nil && len(*in.Description) > 1024 {
		return nil, errConstraint("description", "Member must have length less than or equal to 1024")
	}
	if in.AllowedPattern != nil && len(*in.AllowedPattern) > 1024 {
		return nil, errConstraint("allowedPattern", "Member must have length less than or equal to 1024")
	}
	switch in.Type {
	case "", typeString, typeStringList, typeSecureString:
	default:
		return nil, apiError("UnsupportedParameterType", "The parameter type isn't supported. Verify the type and try again.")
	}
	switch in.Tier {
	case "", tierStandard, tierAdvanced, tierIntelligent:
	default:
		return nil, errConstraint("tier", "Member must satisfy enum value set: [Standard, Advanced, Intelligent-Tiering]")
	}
	if len(in.DataType) > 128 {
		return nil, errConstraint("dataType", "Member must have length less than or equal to 128")
	}
	if _, ok := dataTypes[in.DataType]; !ok && in.DataType != "" {
		return nil, errValidation("The following data type is not supported: " + in.DataType + " (Data type names are all lowercase.)")
	}
	if in.Policies != "" {
		var policies []map[string]any
		if err := json.Unmarshal([]byte(in.Policies), &policies); err != nil {
			return nil, apiError("InvalidPolicyAttributeException", "Invalid policies document: it must be a JSON array of policies.")
		}
	}

	existing := s.params[in.Name]
	var prev *pversion
	if existing != nil {
		prev = existing.latest()
		if !in.Overwrite {
			return nil, apiError("ParameterAlreadyExists",
				"The parameter already exists. To overwrite this value, set the overwrite option in the request to true.")
		}
		if len(in.Tags) > 0 {
			return nil, errValidation("Parameter " + in.Name + ": tags and overwrite can't be used together. To add tags to an existing parameter, use the AddTagsToResource action.")
		}
		if in.Type != "" && in.Type != prev.typ {
			return nil, apiError("HierarchyTypeMismatchException", "Parameter Store doesn't support changing a parameter type in a hierarchy. For example, you can't change a parameter from a String type to a SecureString type. You must create a new, unique parameter.")
		}
		// No data type changes to or from aws:ec2:image or
		// aws:ssm:integration (parameter-store-data-types.html).
		if in.DataType != "" && in.DataType != prev.dataType {
			for _, fixed := range []string{dataImage, dataIntegration} {
				if in.DataType == fixed || prev.dataType == fixed {
					return nil, errValidation("You can't change the data type of parameter " + in.Name + " from " + prev.dataType + " to " + in.DataType + ": a parameter can't be changed to or from the data type " + fixed + ".")
				}
			}
		}
	}

	v := &pversion{typ: in.Type, tier: in.Tier, dataType: in.DataType, policies: in.Policies, keyID: in.KeyId}
	if in.Description != nil {
		v.description = *in.Description
	}
	if in.AllowedPattern != nil {
		v.allowedPattern = *in.AllowedPattern
	}
	if prev != nil {
		// What a version omits it takes from the one it replaces.
		if v.typ == "" {
			v.typ = prev.typ
		}
		if in.Description == nil {
			v.description = prev.description
		}
		if in.AllowedPattern == nil {
			v.allowedPattern = prev.allowedPattern
		}
		if v.dataType == "" {
			v.dataType = prev.dataType
		}
		if v.keyID == "" {
			v.keyID = prev.keyID
		}
		if v.policies == "" {
			v.policies = prev.policies
		}
	}
	if v.typ == "" {
		v.typ = typeString
	}
	if v.dataType == "" {
		v.dataType = dataText
	}
	if v.typ == typeSecureString {
		if v.keyID == "" {
			v.keyID = defaultKeyID
		}
	} else {
		v.keyID = ""
	}
	if rule := dataTypes[v.dataType]; !slices.Contains(rule.types, v.typ) {
		return nil, errValidation("Parameters of the data type " + v.dataType + " must be of the type " + strings.Join(rule.types, " or ") + ".")
	}
	if err := checkDataValue(v.dataType, v.typ, in.Value); err != nil {
		return nil, err
	}
	if v.allowedPattern != "" {
		re, err := regexp.Compile("^(?:" + v.allowedPattern + ")$")
		if err != nil {
			return nil, apiError("InvalidAllowedPatternException",
				"The request AllowedPattern field is invalid: "+v.allowedPattern+". Reason: "+err.Error())
		}
		if !re.MatchString(in.Value) {
			return nil, apiError("ParameterPatternMismatchException",
				"Parameter value, "+in.Value+", doesn't meet the allowed pattern "+v.allowedPattern+".")
		}
	}
	if err := resolveTier(v, prev, in); err != nil {
		return nil, err
	}
	v.value = in.Value

	now := s.clock.Now().Truncate(time.Millisecond)
	v.modified = now
	if existing == nil {
		if v.tier == tierStandard && s.standardCount() >= maxStandardParams {
			return nil, apiError("ParameterLimitExceeded", "You have exceeded the number of parameters for this AWS account. Delete one or more parameters and try again.")
		}
		tags, err := newTags(in.Tags)
		if err != nil {
			return nil, err
		}
		v.version = 1
		s.params[in.Name] = &parameter{name: in.Name, versions: []*pversion{v}, tags: tags}
	} else {
		v.version = prev.version + 1
		if len(existing.versions) >= maxVersions {
			oldest := existing.versions[0]
			if len(oldest.labels) > 0 {
				return nil, apiError("ParameterMaxVersionLimitExceeded", fmt.Sprintf(
					"You attempted to create a new version of %s by calling the PutParameter API with the overwrite flag. Version %d, the oldest version, can't be deleted because it has a label associated with it. Move the label to another version of the parameter, and try again.",
					in.Name, oldest.version))
			}
			existing.versions = existing.versions[1:]
		}
		existing.versions = append(existing.versions, v)
	}
	return map[string]any{"Version": v.version, "Tier": v.tier}, nil
}

// resolveTier settles the tier of a new version: the one asked for, else that
// of the version it replaces, else Standard. A parameter never goes back from
// Advanced to Standard, and Intelligent-Tiering picks Advanced when the value
// or the policies need it.
func resolveTier(v, prev *pversion, in putParameterInput) error {
	advancedType := dataTypes[v.dataType].advancedOnly
	needsAdvanced := len(in.Value) > standardValueBytes || v.policies != "" || advancedType
	switch in.Tier {
	case "":
		if prev != nil {
			v.tier = prev.tier
		} else {
			v.tier = tierStandard
		}
	case tierIntelligent:
		v.tier = tierStandard
		if needsAdvanced || (prev != nil && prev.tier == tierAdvanced) {
			v.tier = tierAdvanced
		}
	default:
		v.tier = in.Tier
	}
	if prev != nil && prev.tier == tierAdvanced && v.tier == tierStandard {
		return errValidation("This parameter uses the advanced-parameter tier. You can't downgrade a parameter from the advanced-parameter tier to the standard-parameter tier. To downgrade, delete the parameter and recreate it.")
	}
	if v.tier == tierStandard {
		if advancedType {
			return errValidation("Parameters of the data type " + v.dataType + " need the advanced-parameter tier. Set Tier to Advanced or Intelligent-Tiering. For more information, see Parameter data types in Parameter Store in the AWS Systems Manager User Guide.")
		}
		if len(in.Value) > standardValueBytes {
			return errValidation("Standard tier parameters support a maximum parameter value of 4096 characters. To create a larger parameter value, upgrade the parameter to use the advanced-parameter tier. For more information, see Managing parameter tiers in the AWS Systems Manager User Guide.")
		}
		if v.policies != "" {
			return errValidation("You can add a policy to a parameter only with the advanced-parameter tier. For more information, see Managing parameter tiers in the AWS Systems Manager User Guide.")
		}
	}
	if len(in.Value) > advancedValueBytes {
		return errValidation("Advanced tier parameters support a maximum parameter value of 8192 characters.")
	}
	return nil
}

func (s *Service) standardCount() int {
	n := 0
	for _, p := range s.params {
		if p.latest().tier == tierStandard {
			n++
		}
	}
	return n
}

func newTags(in []tagKV) (map[string]string, error) {
	tags := map[string]string{}
	return tags, mergeTags(tags, in)
}

// mergeTags adds the tags to dst, those of an existing key replacing it.
func mergeTags(dst map[string]string, in []tagKV) error {
	merged := maps.Clone(dst)
	for _, t := range in {
		if len(t.Key) < 1 || len(t.Key) > 128 {
			return errConstraint("tags.key", "Member must have length between 1 and 128")
		}
		if len(t.Value) > 256 {
			return errConstraint("tags.value", "Member must have length less than or equal to 256")
		}
		if strings.HasPrefix(strings.ToLower(t.Key), "aws:") {
			return errValidation("Invalid tag key: " + t.Key + ". Tag keys can't start with the reserved prefix aws:.")
		}
		merged[t.Key] = t.Value
	}
	if len(merged) > maxTags {
		return apiError("TooManyTagsError", "The Targets parameter includes too many tags. A parameter can have at most 50 tags.")
	}
	clear(dst)
	maps.Copy(dst, merged)
	return nil
}

func tagList(tags map[string]string) []tagKV {
	out := make([]tagKV, 0, len(tags))
	for k, v := range tags {
		out = append(out, tagKV{k, v})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}
