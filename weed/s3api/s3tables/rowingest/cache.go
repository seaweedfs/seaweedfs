package rowingest

import (
	"crypto/sha256"

	"github.com/apache/iceberg-go"
	lru "github.com/hashicorp/golang-lru/v2"
)

// DefaultCacheSize bounds each of a Cache's LRUs.
const DefaultCacheSize = 1024

// maxCachedSymbolBytes is the most enum symbol text a cached writer schema
// may keep, so the writer schema LRU holds at most its size times this
// (64 MiB at DefaultCacheSize) beyond plans sized by the table. A larger
// schema is compiled for its request only.
const maxCachedSymbolBytes = 64 << 10

// Table is the table a payload is validated against: its current schema and
// default partition spec. Clients choose the table UUID and the schema and
// spec IDs, so neither names a definition: the table's incarnation and the
// SHA-256 of the metadata Schema and Spec were parsed from scope the IDs.
type Table struct {
	Incarnation string
	MetadataSum [sha256.Size]byte
	Schema      *iceberg.Schema
	Spec        iceberg.PartitionSpec
}

type schemaKey struct {
	incarnation string
	metadata    [sha256.Size]byte
	schemaID    int
}

type specKey struct {
	schemaKey
	specID int
}

// writerKey is an Avro writer schema, by the SHA-256 of its header text,
// compiled against one table schema.
type writerKey struct {
	schemaKey
	fingerprint [sha256.Size]byte
}

func (t Table) schemaKey() schemaKey {
	return schemaKey{incarnation: t.Incarnation, metadata: t.MetadataSum, schemaID: t.Schema.ID}
}

// Cache shares compiled validators, partitioners and Avro writer schemas
// between requests.
type Cache struct {
	validators    *lru.Cache[schemaKey, *Validator]
	partitioners  *lru.Cache[specKey, *Partitioner]
	writerSchemas *lru.Cache[writerKey, *avroPlan]
}

// NewCache returns a cache holding up to size entries of each kind, or
// DefaultCacheSize when size is not positive.
func NewCache(size int) *Cache {
	if size <= 0 {
		size = DefaultCacheSize
	}
	validators, _ := lru.New[schemaKey, *Validator](size)
	partitioners, _ := lru.New[specKey, *Partitioner](size)
	writerSchemas, _ := lru.New[writerKey, *avroPlan](size)
	return &Cache{validators: validators, partitioners: partitioners, writerSchemas: writerSchemas}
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
	batch, err := v.decode(format, payload, func(text []byte) (*avroPlan, error) {
		key := writerKey{schemaKey: t.schemaKey(), fingerprint: sha256.Sum256(text)}
		if plan, ok := c.writerSchemas.Get(key); ok {
			return plan, nil
		}
		plan, err := v.compileAvroPlan(text)
		if err != nil {
			return nil, err
		}
		if plan.symbolBytes <= maxCachedSymbolBytes {
			c.writerSchemas.Add(key, plan)
		}
		return plan, nil
	})
	if err != nil {
		return nil, err
	}
	if err := p.Assign(batch); err != nil {
		batch.Release()
		return nil, err
	}
	return batch, nil
}
