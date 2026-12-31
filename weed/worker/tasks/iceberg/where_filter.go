package iceberg

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

var (
	whereEqualsPattern = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.+)$`)
	whereInPattern     = regexp.MustCompile(`^(?i)([A-Za-z_][A-Za-z0-9_]*)\s+IN\s*\((.*)\)$`)
)

// errInvalidWhereLiteral marks a where value that its field's type cannot hold.
var errInvalidWhereLiteral = errors.New("invalid where value")

type whereClause struct {
	Field    string
	Literals []string
	Date     bool
}

type partitionPredicate struct {
	Clauses []whereClause
	SpecID  int
}

func validateWhereOperations(where string, ops []string) error {
	if strings.TrimSpace(where) == "" {
		return nil
	}
	for _, op := range ops {
		switch op {
		case "compact", "rewrite_manifests", "rewrite_position_delete_files":
			continue
		default:
			return fmt.Errorf("where filter is only supported for compact, rewrite_position_delete_files, and rewrite_manifests")
		}
	}
	return nil
}

func parsePartitionPredicate(where string, meta table.Metadata) (*partitionPredicate, error) {
	where = strings.TrimSpace(where)
	if where == "" {
		return nil, nil
	}
	if meta == nil {
		return nil, fmt.Errorf("where filter requires table metadata")
	}

	specs := meta.PartitionSpecs()
	if len(specs) == 0 || meta.PartitionSpec().IsUnpartitioned() {
		return nil, fmt.Errorf("where filter is not supported for unpartitioned tables")
	}

	rawClauses := splitWhereConjunction(where)
	clauses := make([]whereClause, 0, len(rawClauses))
	for _, raw := range rawClauses {
		clause, err := parseWhereClause(raw)
		if err != nil {
			return nil, err
		}
		clauses = append(clauses, clause)
	}

	// Validate against the current partition spec only. Historical specs may
	// lack fields added during schema evolution; per-entry matching in Matches()
	// handles those gracefully.
	currentSpec := meta.PartitionSpec()
	for _, clause := range clauses {
		if !specHasFieldByName(currentSpec, clause.Field) {
			return nil, fmt.Errorf("where field %q is not present in current partition spec %d", clause.Field, currentSpec.ID())
		}
	}
	if err := validateDateLiterals(clauses, currentSpec.PartitionType(meta.CurrentSchema())); err != nil {
		return nil, err
	}

	return &partitionPredicate{Clauses: clauses, SpecID: currentSpec.ID()}, nil
}

// validateDateLiterals marks the clauses on date fields and checks their values.
func validateDateLiterals(clauses []whereClause, partitionType *iceberg.StructType) error {
	for _, field := range partitionType.FieldList {
		if _, isDate := field.Type.(iceberg.DateType); !isDate {
			continue
		}
		for i := range clauses {
			if clauses[i].Field != field.Name {
				continue
			}
			clauses[i].Date = true
			for _, literal := range clauses[i].Literals {
				if _, err := parseDateLiteral(literal); err != nil {
					return fmt.Errorf("where field %q: %w", field.Name, err)
				}
			}
		}
	}
	return nil
}

func splitWhereConjunction(where string) []string {
	// Quote-aware split: only split on AND that appears outside quotes.
	var parts []string
	var current strings.Builder
	var quote rune
	runes := []rune(where)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if quote != 0 {
			current.WriteRune(r)
			if r == quote {
				quote = 0
			}
			continue
		}
		if r == '\'' || r == '"' {
			quote = r
			current.WriteRune(r)
			continue
		}
		// Check for case-insensitive AND surrounded by whitespace.
		if (r == 'A' || r == 'a') && i+3 < len(runes) {
			candidate := string(runes[i : i+3])
			if strings.EqualFold(candidate, "AND") {
				before := i > 0 && isWhitespace(runes[i-1])
				after := i+3 < len(runes) && isWhitespace(runes[i+3])
				if before && after {
					part := strings.TrimSpace(current.String())
					if part != "" {
						parts = append(parts, part)
					}
					current.Reset()
					i += 3 // skip "AND" + the after-space will be consumed next iteration
					continue
				}
			}
		}
		current.WriteRune(r)
	}
	if part := strings.TrimSpace(current.String()); part != "" {
		parts = append(parts, part)
	}
	return parts
}

func isWhitespace(r rune) bool {
	return r == ' ' || r == '\t' || r == '\n' || r == '\r'
}

func parseWhereClause(raw string) (whereClause, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return whereClause{}, fmt.Errorf("empty where clause")
	}
	if matches := whereInPattern.FindStringSubmatch(raw); matches != nil {
		literals, err := splitLiteralList(matches[2])
		if err != nil {
			return whereClause{}, err
		}
		if len(literals) == 0 {
			return whereClause{}, fmt.Errorf("empty IN list in where clause %q", raw)
		}
		return whereClause{Field: matches[1], Literals: literals}, nil
	}
	if matches := whereEqualsPattern.FindStringSubmatch(raw); matches != nil {
		return whereClause{Field: matches[1], Literals: []string{strings.TrimSpace(matches[2])}}, nil
	}
	return whereClause{}, fmt.Errorf("unsupported where clause %q", raw)
}

func splitLiteralList(raw string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var (
		literals []string
		current  strings.Builder
		quote    rune
	)
	for _, r := range raw {
		switch {
		case quote != 0:
			current.WriteRune(r)
			if r == quote {
				quote = 0
			}
		case r == '\'' || r == '"':
			quote = r
			current.WriteRune(r)
		case r == ',':
			literal := strings.TrimSpace(current.String())
			if literal != "" {
				literals = append(literals, literal)
			}
			current.Reset()
		default:
			current.WriteRune(r)
		}
	}
	if quote != 0 {
		return nil, fmt.Errorf("unterminated quoted literal in IN list")
	}
	if literal := strings.TrimSpace(current.String()); literal != "" {
		literals = append(literals, literal)
	}
	return literals, nil
}

func specHasFieldByName(spec iceberg.PartitionSpec, fieldName string) bool {
	for _, field := range spec.Fields() {
		if field.Name == fieldName {
			return true
		}
	}
	return false
}

func specByID(meta table.Metadata) map[int]iceberg.PartitionSpec {
	result := make(map[int]iceberg.PartitionSpec)
	if meta == nil {
		return result
	}
	for _, spec := range meta.PartitionSpecs() {
		result[spec.ID()] = spec
	}
	return result
}

// manifestSchema is the schema the table's manifests are read and written
// with: the current one, plus every column an older partition spec was built on
// that the table has dropped since. A partition field takes its type from its
// source column. Without the column the type is unknown: a manifest written
// that way holds null for the partition of every file, and partitions compared
// that way are all equal. Either way deletes stop matching the data files they
// were written for.
func manifestSchema(meta table.Metadata) *iceberg.Schema {
	current := meta.CurrentSchema()
	fields := append([]iceberg.NestedField{}, current.Fields()...)
	added := make(map[int]bool)
	for _, spec := range meta.PartitionSpecs() {
		for _, field := range spec.Fields() {
			for _, id := range field.SourceIDs {
				if _, ok := current.FindFieldByID(id); ok || added[id] {
					continue
				}
				// the newest schema that had it
				var dropped iceberg.NestedField
				from := -1
				for _, schema := range meta.Schemas() {
					if f, ok := schema.FindFieldByID(id); ok && schema.ID > from {
						dropped, from = f, schema.ID
					}
				}
				if from < 0 {
					continue // checkSpecSources refuses the spec
				}
				added[id] = true
				// Another column may have taken its name since.
				fields = append(fields, iceberg.NestedField{ID: id, Name: fmt.Sprintf("dropped-%d-%s", id, dropped.Name), Type: dropped.Type})
			}
		}
	}
	if len(added) == 0 {
		return current
	}
	return iceberg.NewSchemaWithIdentifiers(current.ID, current.IdentifierFieldIDs, fields...)
}

// checkSpecSources refuses a spec whose manifests cannot be written again:
//   - a source column is in no schema of the table any more, so its partition
//     values cannot be typed;
//   - two partition fields are Avro fixed types of one name. iceberg-go names
//     every decimal "fixed", and a uuid or a fixed(n) by its type alone. The
//     second field is written as a reference to the first one's name, which
//     PyIceberg 0.12 cannot read, or is refused when the sizes differ.
func checkSpecSources(spec iceberg.PartitionSpec, schema *iceberg.Schema) error {
	fields := spec.PartitionType(schema).FieldList
	for i := 0; i < spec.NumFields(); i++ {
		field := spec.Field(i)
		if _, void := field.Transform.(iceberg.VoidTransform); void {
			continue
		}
		// A bucket, year, month, day or hour has its own type, whatever the source.
		if _, unknown := fields[i].Type.(iceberg.UnknownType); unknown {
			return fmt.Errorf("partition field %q of spec %d: its source column %v is in no schema of the table", field.Name, spec.ID(), field.SourceIDs)
		}
	}
	named := make(map[string]string)
	for _, field := range fields { // a void field is written with its type too
		var name string
		switch t := field.Type.(type) {
		case iceberg.DecimalType:
			name = "decimal"
		case iceberg.FixedType:
			name = t.String()
		case iceberg.UUIDType:
			name = "uuid"
		default:
			continue
		}
		if other, ok := named[name]; ok {
			return fmt.Errorf("partition fields %q and %q of spec %d are both %s: their manifest could not be read by every engine", other, field.Name, spec.ID(), name)
		}
		named[name] = field.Name
	}
	return nil
}

// checkManifestSpecs is checkSpecSources for the spec of each manifest.
func checkManifestSpecs(manifests []iceberg.ManifestFile, specs map[int]iceberg.PartitionSpec, schema *iceberg.Schema) error {
	for _, mf := range manifests {
		if spec, ok := specs[int(mf.PartitionSpecID())]; ok {
			if err := checkSpecSources(spec, schema); err != nil {
				return err
			}
		}
	}
	return nil
}

// writableManifests leaves out the manifests checkSpecSources refuses, and the
// data manifests when merging them would leave as many: each is the only one of
// its spec, or none lists a live file. A count the manifest list does not give
// is taken for a live file.
func writableManifests(manifests []iceberg.ManifestFile, meta table.Metadata) []iceberg.ManifestFile {
	specs, schema := specByID(meta), manifestSchema(meta)
	out := make([]iceberg.ManifestFile, 0, len(manifests))
	live, data := make(map[int32]bool), 0 // the specs with a live file, and the data manifests
	for _, mf := range manifests {
		if spec, ok := specs[int(mf.PartitionSpecID())]; ok && checkSpecSources(spec, schema) != nil {
			continue
		}
		out = append(out, mf)
		if mf.ManifestContent() == iceberg.ManifestContentData {
			data++
			if mf.HasAddedFiles() || mf.HasExistingFiles() {
				live[mf.PartitionSpecID()] = true
			}
		}
	}
	if len(live) == 0 || data <= len(live) {
		out = slices.DeleteFunc(out, func(mf iceberg.ManifestFile) bool { return mf.ManifestContent() == iceberg.ManifestContentData })
	}
	return out
}

// deleteManifestsOf is the manifests that list delete files.
func deleteManifestsOf(manifests []iceberg.ManifestFile) []iceberg.ManifestFile {
	var out []iceberg.ManifestFile
	for _, mf := range manifests {
		if mf.ManifestContent() == iceberg.ManifestContentDeletes {
			out = append(out, mf)
		}
	}
	return out
}

func (p *partitionPredicate) Matches(spec iceberg.PartitionSpec, partition map[int]any) (bool, error) {
	if p == nil {
		return true, nil
	}

	valuesByName := make(map[string]any)
	for _, field := range spec.Fields() {
		if value, ok := partition[field.FieldID]; ok {
			// The spec lets a writer store a day partition as a plain int.
			if days, isInt := value.(int32); isInt && (iceberg.DayTransform{}).Equals(field.Transform) {
				value = iceberg.Date(days)
			}
			valuesByName[field.Name] = value
		}
	}

	// An older spec may have used a field's name for another type.
	olderSpec := spec.ID() != p.SpecID
	for _, clause := range p.Clauses {
		actual, ok := valuesByName[clause.Field]
		if !ok {
			// Field not present in this spec (e.g. older spec before schema
			// evolution). Skip this entry rather than erroring.
			return false, nil
		}
		if _, isDate := actual.(iceberg.Date); olderSpec && isDate != clause.Date {
			return false, nil
		}
		matched := false
		for _, literal := range clause.Literals {
			ok, err := literalMatchesActual(literal, actual)
			if err != nil && !olderSpec {
				return false, fmt.Errorf("where field %q: %w", clause.Field, err)
			}
			if ok {
				matched = true
				break
			}
		}
		if !matched {
			return false, nil
		}
	}
	return true, nil
}

// matchesAll reports whether a manifest holds entries and all of them match,
// which is when rewrite_manifests may merge it.
func (p *partitionPredicate) matchesAll(spec iceberg.PartitionSpec, entries []iceberg.ManifestEntry) (bool, error) {
	for _, entry := range entries {
		match, err := p.Matches(spec, entry.DataFile().Partition())
		if err != nil || !match {
			return false, err
		}
	}
	return len(entries) > 0, nil
}

func literalMatchesActual(raw string, actual any) (bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return false, fmt.Errorf("empty literal")
	}

	switch v := actual.(type) {
	case string:
		value, err := unquoteLiteral(raw)
		if err != nil {
			return false, err
		}
		return v == value, nil
	case bool:
		value, err := strconv.ParseBool(strings.ToLower(strings.TrimSpace(raw)))
		if err != nil {
			return false, fmt.Errorf("parse bool literal %q: %w", raw, err)
		}
		return v == value, nil
	case int:
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return false, fmt.Errorf("parse int literal %q: %w", raw, err)
		}
		return int64(v) == value, nil
	case int32:
		value, err := strconv.ParseInt(raw, 10, 32)
		if err != nil {
			return false, fmt.Errorf("parse int32 literal %q: %w", raw, err)
		}
		return v == int32(value), nil
	case int64:
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return false, fmt.Errorf("parse int64 literal %q: %w", raw, err)
		}
		return v == value, nil
	case float32:
		value, err := strconv.ParseFloat(raw, 32)
		if err != nil {
			return false, fmt.Errorf("parse float32 literal %q: %w", raw, err)
		}
		return v == float32(value), nil
	case float64:
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return false, fmt.Errorf("parse float64 literal %q: %w", raw, err)
		}
		return v == value, nil
	case iceberg.Date:
		value, err := parseDateLiteral(raw)
		if err != nil {
			return false, err
		}
		return v == value, nil
	default:
		value, err := unquoteLiteral(raw)
		if err != nil {
			return false, err
		}
		return fmt.Sprint(actual) == value, nil
	}
}

// maxDateLiteral is 9999-12-31, the last date YYYY-MM-DD can hold.
const maxDateLiteral = 2932896

// parseDateLiteral reads YYYY-MM-DD, or an unquoted number of days since
// 1970-01-01, which is what a date partition stores. '2026' and 20260315 are
// mistyped dates, not day numbers.
func parseDateLiteral(raw string) (iceberg.Date, error) {
	value, err := unquoteLiteral(raw)
	if err != nil {
		return 0, err
	}
	if day, err := time.Parse(time.DateOnly, value); err == nil {
		return iceberg.Date(day.Unix() / (24 * 60 * 60)), nil
	}
	days, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
	if err != nil || days > maxDateLiteral {
		return 0, fmt.Errorf("%w: %s is not a date, want 'YYYY-MM-DD'", errInvalidWhereLiteral, raw)
	}
	return iceberg.Date(days), nil
}

func unquoteLiteral(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if len(raw) >= 2 {
		if (raw[0] == '\'' && raw[len(raw)-1] == '\'') || (raw[0] == '"' && raw[len(raw)-1] == '"') {
			return raw[1 : len(raw)-1], nil
		}
	}
	return raw, nil
}
