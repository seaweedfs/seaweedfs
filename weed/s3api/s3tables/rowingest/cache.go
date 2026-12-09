package rowingest

import (
	"github.com/apache/iceberg-go"
	lru "github.com/hashicorp/golang-lru/v2"
)

// DefaultCacheSize bounds each of a Cache's LRUs.
const DefaultCacheSize = 1024

// Table is the table a payload is validated against: its current schema and
// default partition spec. Schema and spec IDs are only unique within one
// table, so the tenant and table UUID scope them.
type Table struct {
	Tenant string
	UUID   string
	Schema *iceberg.Schema
	Spec   iceberg.PartitionSpec
}

type schemaKey struct {
	tenant   string
	table    string
	schemaID int
}

type specKey struct {
	schemaKey
	specID int
}

func (t Table) schemaKey() schemaKey {
	return schemaKey{tenant: t.Tenant, table: t.UUID, schemaID: t.Schema.ID}
}

// Cache shares compiled validators and partitioners between requests.
type Cache struct {
	validators   *lru.Cache[schemaKey, *Validator]
	partitioners *lru.Cache[specKey, *Partitioner]
}

// NewCache returns a cache holding up to size entries of each kind, or
// DefaultCacheSize when size is not positive.
func NewCache(size int) *Cache {
	if size <= 0 {
		size = DefaultCacheSize
	}
	validators, _ := lru.New[schemaKey, *Validator](size)
	partitioners, _ := lru.New[specKey, *Partitioner](size)
	return &Cache{validators: validators, partitioners: partitioners}
}

// Validator returns the table's validator for its schema.
func (c *Cache) Validator(t Table) (*Validator, error) {
	key := t.schemaKey()
	if v, ok := c.validators.Get(key); ok {
		return v, nil
	}
	v, err := NewValidator(t.Schema)
	if err != nil {
		return nil, err
	}
	c.validators.Add(key, v)
	return v, nil
}

// Partitioner returns the table's partitioner for its schema and spec.
func (c *Cache) Partitioner(t Table) (*Partitioner, error) {
	key := specKey{schemaKey: t.schemaKey(), specID: t.Spec.ID()}
	if p, ok := c.partitioners.Get(key); ok {
		return p, nil
	}
	p, err := NewPartitioner(t.Schema, t.Spec)
	if err != nil {
		return nil, err
	}
	c.partitioners.Add(key, p)
	return p, nil
}

// Decode validates payload as rows of t and assigns their partition tuples.
func (c *Cache) Decode(t Table, format Format, payload []byte) (*Batch, error) {
	v, err := c.Validator(t)
	if err != nil {
		return nil, err
	}
	p, err := c.Partitioner(t)
	if err != nil {
		return nil, err
	}
	batch, err := v.Decode(format, payload)
	if err != nil {
		return nil, err
	}
	if err := p.Assign(batch); err != nil {
		batch.Release()
		return nil, err
	}
	return batch, nil
}
