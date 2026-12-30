package iceberg

import (
	"fmt"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/glog"
)

type compactionRewritePlan struct {
	strategy   string
	sortFields []compactionSortField
	// set for the spatial strategy (spatial_order.go)
	spatial *spatialPlan
	// Carried on the plan so the merge does not need the whole Config.
	bufferRows int64
	spillDir   string
	// fullBins: Config.CompactFullBins
	fullBins bool
}

type compactionSortField struct {
	path       string
	descending bool
	nullsFirst bool
}

func resolveCompactionRewritePlan(config Config, meta table.Metadata) (*compactionRewritePlan, error) {
	plan, err := resolveCompactionStrategy(config, meta)
	if plan != nil {
		plan.fullBins = config.CompactFullBins
	}
	return plan, err
}

func resolveCompactionStrategy(config Config, meta table.Metadata) (*compactionRewritePlan, error) {
	strategy := strings.TrimSpace(strings.ToLower(config.RewriteStrategy))
	if strategy == "" {
		strategy = defaultRewriteStrategy
	}
	// A v3 table with one geometry column and no declared sort order is written in spatial order whatever the
	// strategy (spatial_order.go); a declared sort order is honoured as before.
	if strategy == defaultRewriteStrategy || strategy == rewriteStrategyAuto || strategy == "sort" {
		if sp := resolveSpatialPlan(config, meta); sp != nil {
			return &compactionRewritePlan{strategy: rewriteStrategySpatial, spatial: sp, bufferRows: config.SortBufferRows, spillDir: config.SortSpillDir}, nil
		}
	}
	if strategy == defaultRewriteStrategy {
		return &compactionRewritePlan{strategy: defaultRewriteStrategy}, nil
	}
	// "auto" sorts tables that declare a usable sort order and bin-packs the
	// rest, so an unsorted table is not an error the way an explicit "sort" is.
	if strategy == rewriteStrategyAuto {
		sortFields, err := resolveCompactionSortFields(meta)
		if err != nil {
			glog.V(2).Infof("iceberg compact: auto strategy falling back to binpack: %v", err)
			return &compactionRewritePlan{strategy: defaultRewriteStrategy}, nil
		}
		return newSortPlan(config, sortFields), nil
	}
	if strategy != "sort" {
		return nil, fmt.Errorf("unsupported rewrite strategy %q", config.RewriteStrategy)
	}

	sortFields, err := resolveCompactionSortFields(meta)
	if err != nil {
		if err == errUnsupportedTableSortOrder {
			glog.V(2).Infof("iceberg compact: falling back to binpack because the table sort order is not supported")
			return &compactionRewritePlan{strategy: defaultRewriteStrategy}, nil
		}
		return nil, err
	}

	return newSortPlan(config, sortFields), nil
}

// newSortPlan pairs the resolved sort fields with the settings the sorted
// merge needs while writing.
func newSortPlan(config Config, sortFields []compactionSortField) *compactionRewritePlan {
	return &compactionRewritePlan{
		strategy:   "sort",
		sortFields: sortFields,
		bufferRows: config.SortBufferRows,
		spillDir:   config.SortSpillDir,
	}
}

var errUnsupportedTableSortOrder = fmt.Errorf("unsupported table sort order")

func resolveCompactionSortFields(meta table.Metadata) ([]compactionSortField, error) {
	if meta == nil || meta.CurrentSchema() == nil {
		return nil, fmt.Errorf("sort rewrite requires table schema metadata")
	}

	sortOrder := meta.SortOrder()
	if sortOrder.IsUnsorted() {
		return nil, fmt.Errorf("sort rewrite requires a table sort order")
	}

	schema := meta.CurrentSchema()
	seen := make(map[string]struct{})
	fields := make([]compactionSortField, 0, sortOrder.Len())
	for _, sortField := range sortOrder.Fields() {
		if _, ok := sortField.Transform.(iceberg.IdentityTransform); !ok {
			return nil, errUnsupportedTableSortOrder
		}

		field, ok := schema.FindFieldByID(sortField.FirstSourceID())
		if !ok {
			return nil, fmt.Errorf("table sort field %d not found in schema", sortField.FirstSourceID())
		}
		if _, ok := field.Type.(iceberg.PrimitiveType); !ok {
			return nil, fmt.Errorf("table sort field %q is not a primitive column", field.Name)
		}

		columnPath, ok := schema.FindColumnName(sortField.FirstSourceID())
		if !ok {
			columnPath = field.Name
		}
		normalizedPath := strings.ToLower(columnPath)
		if _, exists := seen[normalizedPath]; exists {
			return nil, fmt.Errorf("duplicate sort field %q", columnPath)
		}
		seen[normalizedPath] = struct{}{}

		fields = append(fields, compactionSortField{
			path:       columnPath,
			descending: sortField.Direction == table.SortDESC,
			nullsFirst: sortField.NullOrder == table.NullsFirst,
		})
	}

	if len(fields) == 0 {
		return nil, fmt.Errorf("sort rewrite requires at least one sort field")
	}
	return fields, nil
}

// sorts reports whether the plan sorts rows (sort or spatial): the sort input cap applies to both.
func (p *compactionRewritePlan) sorts() bool {
	return p != nil && (p.strategy == "sort" || p.strategy == rewriteStrategySpatial)
}

func compactionTargetSizeForPlan(config Config, plan *compactionRewritePlan) int64 {
	targetSize := config.TargetFileSizeBytes
	if plan.sorts() && config.SortMaxInputBytes > 0 && config.SortMaxInputBytes < targetSize {
		return config.SortMaxInputBytes
	}
	return targetSize
}

// compactionInputCapForPlan is the most input bytes one sorted bin may read; 0 = no cap.
func compactionInputCapForPlan(config Config, plan *compactionRewritePlan) int64 {
	if !plan.sorts() || config.SortMaxInputBytes <= 0 {
		return 0
	}
	return config.SortMaxInputBytes
}

// deleteHeavyInputCapForPlan is compactionInputCapForPlan for the bins that are
// packed by their live bytes: those may read many times that, so the limit of
// one job holds for each of them too.
func deleteHeavyInputCapForPlan(config Config, plan *compactionRewritePlan) int64 {
	inputCap := compactionInputCapForPlan(config, plan)
	if limit := config.CompactMaxInputBytes; limit > 0 && (inputCap == 0 || limit < inputCap) {
		return limit
	}
	return inputCap
}

func filterCompactionBinsByPlan(bins []compactionBin, config Config, plan *compactionRewritePlan) []compactionBin {
	inputCap := compactionInputCapForPlan(config, plan)
	if inputCap <= 0 {
		return bins
	}

	filtered := make([]compactionBin, 0, len(bins))
	for _, bin := range bins {
		if bin.DropOnly || bin.TotalSize <= inputCap {
			filtered = append(filtered, bin)
		}
	}
	return filtered
}

func compactionNoEligibleMessage(config Config, plan *compactionRewritePlan, initialBinCount int) string {
	if plan.sorts() && config.SortMaxInputBytes > 0 && initialBinCount > 0 {
		return fmt.Sprintf("no files eligible for sorted compaction within %d MB sort input cap", config.SortMaxInputBytes/bytesPerMB)
	}
	return "no files eligible for compaction"
}

func (p *compactionRewritePlan) summaryLabel() string {
	if p != nil && p.strategy == rewriteStrategySpatial && p.spatial != nil {
		return fmt.Sprintf("spatial (%s)", p.spatial.column)
	}
	if p == nil || p.strategy != "sort" {
		return defaultRewriteStrategy
	}

	paths := make([]string, 0, len(p.sortFields))
	for _, field := range p.sortFields {
		label := field.path
		if field.descending {
			label += " desc"
		} else {
			label += " asc"
		}
		if field.nullsFirst {
			label += " nulls-first"
		} else {
			label += " nulls-last"
		}
		paths = append(paths, label)
	}
	return fmt.Sprintf("sort (%s)", strings.Join(paths, ", "))
}

func (p *compactionRewritePlan) parquetSortingColumns(pqSchema *parquet.Schema) ([]parquet.SortingColumn, error) {
	if p == nil || p.strategy != "sort" {
		return nil, nil
	}
	if pqSchema == nil {
		return nil, fmt.Errorf("parquet schema is required for sort rewrite")
	}

	columns := make([]parquet.SortingColumn, 0, len(p.sortFields))
	for _, field := range p.sortFields {
		path := strings.Split(field.path, ".")
		if _, ok := pqSchema.Lookup(path...); !ok {
			return nil, fmt.Errorf("parquet schema missing sort field %q", field.path)
		}

		var column parquet.SortingColumn
		if field.descending {
			column = parquet.Descending(path...)
		} else {
			column = parquet.Ascending(path...)
		}
		if field.nullsFirst {
			column = parquet.NullsFirst(column)
		}
		columns = append(columns, column)
	}
	return columns, nil
}
