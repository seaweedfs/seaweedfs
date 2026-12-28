// Package lifecycle_xml is the XML wire-form for S3 BucketLifecycleConfiguration:
// the structs S3 PutBucketLifecycleConfiguration accepts and
// GetBucketLifecycleConfiguration returns. It lives outside weed/s3api so
// callers outside that package (shell, lifecycle worker) can parse and
// emit the same shape without pulling weed/s3api's full dependency graph
// — weed/s3api transitively imports weed/server, which imports weed/shell.
//
// Conversion to the engine-friendly canonical form
// (weed/s3api/s3lifecycle.Rule) lives next to the types here as
// LifecycleToCanonical.
package lifecycle_xml

import (
	"encoding/xml"
	"time"
)

// RuleStatus represents lifecycle rule status.
type RuleStatus string

// Supported status types.
const (
	Enabled  RuleStatus = "Enabled"
	Disabled RuleStatus = "Disabled"
)

// Tag is the lifecycle filter tag pair. Defined locally so this package
// has no dependency on weed/s3api.
type Tag struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}

// Lifecycle - Configuration for bucket lifecycle.
type Lifecycle struct {
	XMLName xml.Name `xml:"LifecycleConfiguration"`
	Rules   []Rule   `xml:"Rule"`
}

// Rule - a rule for lifecycle configuration.
type Rule struct {
	XMLName                        xml.Name                       `xml:"Rule"`
	ID                             string                         `xml:"ID,omitempty"`
	Status                         RuleStatus                     `xml:"Status"`
	Filter                         Filter                         `xml:"Filter,omitempty"`
	Prefix                         Prefix                         `xml:"Prefix,omitempty"`
	Expiration                     Expiration                     `xml:"Expiration,omitempty"`
	Transition                     Transition                     `xml:"Transition,omitempty"`
	NoncurrentVersionExpiration    NoncurrentVersionExpiration    `xml:"NoncurrentVersionExpiration,omitempty"`
	NoncurrentVersionTransition    NoncurrentVersionTransition    `xml:"NoncurrentVersionTransition,omitempty"`
	AbortIncompleteMultipartUpload AbortIncompleteMultipartUpload `xml:"AbortIncompleteMultipartUpload,omitempty"`
}

// Filter - a filter for a lifecycle configuration Rule.
type Filter struct {
	XMLName xml.Name `xml:"Filter"`
	set     bool

	Prefix Prefix

	And    And
	andSet bool

	Tag    Tag
	tagSet bool

	ObjectSizeGreaterThan int64
	ObjectSizeLessThan    int64

	predicates     int
	repeated       bool
	hasGreaterThan bool
	hasLessThan    bool
}

// Prefix holds the prefix xml tag in <Rule> and <Filter>
type Prefix struct {
	XMLName xml.Name `xml:"Prefix"`
	set     bool

	val string
}

func (p Prefix) String() string {
	return p.val
}

// Set returns whether the Prefix carries a value (vs being absent).
func (p Prefix) Set() bool { return p.set }

// Val returns the prefix string. Empty when !Set.
func (p Prefix) Val() string { return p.val }

// NewPrefix builds a Prefix marked as set.
func NewPrefix(val string) Prefix { return Prefix{val: val, set: true} }

// NewExpirationDays builds an Expiration with Days set.
func NewExpirationDays(days int) Expiration { return Expiration{Days: days, set: true} }

// Set reports whether this Filter is present in the XML.
func (f Filter) Set() bool { return f.set }

// AndSet reports whether the Filter contains an <And> branch.
func (f Filter) AndSet() bool { return f.andSet }

// TagSet reports whether the Filter contains a single <Tag> branch.
func (f Filter) TagSet() bool { return f.tagSet }

// Single reports whether the Filter was given once, holds at most one of
// Prefix, Tag, And and the size bounds, and repeats none inside And.
func (f Filter) Single() bool { return !f.repeated && f.predicates <= 1 }

// Empty reports whether the Filter selects every object.
func (f Filter) Empty() bool {
	return !f.andSet && !f.tagSet && f.Prefix.val == "" && f.ObjectSizeGreaterThan == 0 && !f.hasGreaterThan && !f.hasLessThan
}

// SizeRange returns the size bounds of the Filter or of its And, and whether
// ObjectSizeLessThan was given, 0 included.
func (f Filter) SizeRange() (greaterThan, lessThan int64, hasLessThan bool) {
	if f.andSet {
		return f.And.ObjectSizeGreaterThan, f.And.ObjectSizeLessThan, f.hasLessThan
	}
	return f.ObjectSizeGreaterThan, f.ObjectSizeLessThan, f.hasLessThan
}

// Set reports whether the Transition element was present.
func (t Transition) Set() bool { return t.set }

// Set reports whether the NoncurrentVersionTransition element was present.
func (n NoncurrentVersionTransition) Set() bool { return n.set }

// Set reports whether the Expiration element was present.
func (e Expiration) Set() bool { return e.set }

// HasDays reports whether the Expiration element has a Days, 0 included.
func (e Expiration) HasDays() bool { return e.hasDays }

// Set reports whether the NoncurrentVersionExpiration element was present.
func (n NoncurrentVersionExpiration) Set() bool { return n.set }

// Set reports whether the AbortIncompleteMultipartUpload element was present.
func (a AbortIncompleteMultipartUpload) Set() bool { return a.set }

// Val reports whether ExpiredObjectDeleteMarker is true.
func (b ExpireDeleteMarker) Val() bool { return b.val }

// MarshalXML encodes Prefix field into an XML form.
func (p Prefix) MarshalXML(e *xml.Encoder, startElement xml.StartElement) error {
	if !p.set {
		return nil
	}
	return e.EncodeElement(p.val, startElement)
}

func (p *Prefix) UnmarshalXML(d *xml.Decoder, startElement xml.StartElement) error {
	prefix := ""
	_ = d.DecodeElement(&prefix, &startElement)
	*p = Prefix{set: true, val: prefix}
	return nil
}

// MarshalXML encodes Filter field into an XML form.
func (f Filter) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	if !f.set {
		return nil
	}
	if err := e.EncodeToken(start); err != nil {
		return err
	}
	if f.andSet {
		var and any = f.And
		if f.hasGreaterThan && f.And.ObjectSizeGreaterThan == 0 {
			// omitempty would drop a bound of 0
			and = struct {
				And
				ObjectSizeGreaterThan int64 `xml:"ObjectSizeGreaterThan"`
			}{And: f.And}
		}
		if err := e.EncodeElement(and, xml.StartElement{Name: xml.Name{Local: "And"}}); err != nil {
			return err
		}
	} else if f.tagSet {
		if err := e.EncodeElement(f.Tag, xml.StartElement{Name: xml.Name{Local: "Tag"}}); err != nil {
			return err
		}
	} else {
		if err := e.EncodeElement(f.Prefix, xml.StartElement{Name: xml.Name{Local: "Prefix"}}); err != nil {
			return err
		}
	}
	if f.ObjectSizeGreaterThan > 0 || f.hasGreaterThan && !f.andSet {
		if err := e.EncodeElement(f.ObjectSizeGreaterThan, xml.StartElement{Name: xml.Name{Local: "ObjectSizeGreaterThan"}}); err != nil {
			return err
		}
	}
	if f.ObjectSizeLessThan > 0 {
		if err := e.EncodeElement(f.ObjectSizeLessThan, xml.StartElement{Name: xml.Name{Local: "ObjectSizeLessThan"}}); err != nil {
			return err
		}
	}
	return e.EncodeToken(xml.EndElement{Name: start.Name})
}

// UnmarshalXML decodes Filter from XML, handling all child elements.
func (f *Filter) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	f.repeated = f.set
	f.set = true
	for {
		tok, err := d.Token()
		if err != nil {
			return err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			f.predicates++
			switch t.Name.Local {
			case "Prefix":
				if err := d.DecodeElement(&f.Prefix, &t); err != nil {
					return err
				}
			case "Tag":
				f.tagSet = true
				if err := d.DecodeElement(&f.Tag, &t); err != nil {
					return err
				}
			case "And":
				f.andSet = true
				// every occurrence, to see one given twice; the last one counts
				and := struct {
					*And
					Prefix      []Prefix `xml:"Prefix"`
					GreaterThan []int64  `xml:"ObjectSizeGreaterThan"`
					LessThan    []int64  `xml:"ObjectSizeLessThan"`
				}{And: &f.And}
				if err := d.DecodeElement(&and, &t); err != nil {
					return err
				}
				f.repeated = f.repeated || len(and.Prefix) > 1 || len(and.GreaterThan) > 1 || len(and.LessThan) > 1
				for _, v := range and.Prefix {
					f.And.Prefix = v
				}
				for _, v := range and.GreaterThan {
					f.And.ObjectSizeGreaterThan, f.hasGreaterThan = v, true
				}
				for _, v := range and.LessThan {
					f.And.ObjectSizeLessThan, f.hasLessThan = v, true
				}
			case "ObjectSizeGreaterThan":
				f.hasGreaterThan = true
				if err := d.DecodeElement(&f.ObjectSizeGreaterThan, &t); err != nil {
					return err
				}
			case "ObjectSizeLessThan":
				f.hasLessThan = true
				if err := d.DecodeElement(&f.ObjectSizeLessThan, &t); err != nil {
					return err
				}
			default:
				f.predicates--
				if err := d.Skip(); err != nil {
					return err
				}
			}
		case xml.EndElement:
			return nil
		}
	}
}

// And - a tag to combine a prefix and multiple tags for lifecycle configuration rule.
type And struct {
	XMLName               xml.Name `xml:"And"`
	Prefix                Prefix   `xml:"Prefix,omitempty"`
	Tags                  []Tag    `xml:"Tag,omitempty"`
	ObjectSizeGreaterThan int64    `xml:"ObjectSizeGreaterThan,omitempty"`
	ObjectSizeLessThan    int64    `xml:"ObjectSizeLessThan,omitempty"`
}

// Expiration - expiration actions for a rule in lifecycle configuration.
type Expiration struct {
	XMLName      xml.Name           `xml:"Expiration"`
	Days         int                `xml:"Days,omitempty"`
	Date         ExpirationDate     `xml:"Date,omitempty"`
	DeleteMarker ExpireDeleteMarker `xml:"ExpiredObjectDeleteMarker"`

	set     bool
	hasDays bool
}

// MarshalXML encodes expiration field into an XML form.
func (e Expiration) MarshalXML(enc *xml.Encoder, startElement xml.StartElement) error {
	if !e.set {
		return nil
	}
	type expirationWrapper Expiration
	return enc.EncodeElement(expirationWrapper(e), startElement)
}

func (e *Expiration) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	type wrapper Expiration
	var w struct {
		XMLName xml.Name `xml:"Expiration"`
		wrapper
		Days *int `xml:"Days"`
	}
	if err := d.DecodeElement(&w, &start); err != nil {
		return err
	}
	*e = Expiration(w.wrapper)
	e.XMLName, e.set = w.XMLName, true
	if w.Days != nil {
		e.Days, e.hasDays = *w.Days, true
	}
	return nil
}

// ExpireDeleteMarker represents value of ExpiredObjectDeleteMarker field in Expiration XML element.
type ExpireDeleteMarker struct {
	val bool
	set bool
}

// MarshalXML encodes delete marker boolean into an XML form.
func (b ExpireDeleteMarker) MarshalXML(e *xml.Encoder, startElement xml.StartElement) error {
	if !b.set {
		return nil
	}
	return e.EncodeElement(b.val, startElement)
}

func (b *ExpireDeleteMarker) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var v bool
	if err := d.DecodeElement(&v, &start); err != nil {
		return err
	}
	*b = ExpireDeleteMarker{val: v, set: true}
	return nil
}

// ExpirationDate is a embedded type containing time.Time to unmarshal
// Date in Expiration
type ExpirationDate struct {
	time.Time
}

// MarshalXML encodes expiration date if it is non-zero and encodes
// empty string otherwise
func (eDate ExpirationDate) MarshalXML(e *xml.Encoder, startElement xml.StartElement) error {
	if eDate.Time.IsZero() {
		return nil
	}
	return e.EncodeElement(eDate.Format(time.RFC3339), startElement)
}

// Transition - transition actions for a rule in lifecycle configuration.
type Transition struct {
	XMLName      xml.Name  `xml:"Transition"`
	Days         int       `xml:"Days,omitempty"`
	Date         time.Time `xml:"Date,omitempty"`
	StorageClass string    `xml:"StorageClass,omitempty"`

	set bool
}

// MarshalXML encodes transition field into an XML form.
func (t Transition) MarshalXML(enc *xml.Encoder, start xml.StartElement) error {
	if !t.set {
		return nil
	}
	type transitionWrapper Transition
	return enc.EncodeElement(transitionWrapper(t), start)
}

func (t *Transition) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	type wrapper Transition
	var w wrapper
	if err := d.DecodeElement(&w, &start); err != nil {
		return err
	}
	*t = Transition(w)
	t.set = true
	return nil
}

// TransitionDays is a type alias to unmarshal Days in Transition
type TransitionDays int

// NoncurrentVersionExpiration - expiration actions for non-current object versions.
type NoncurrentVersionExpiration struct {
	XMLName                 xml.Name `xml:"NoncurrentVersionExpiration"`
	NoncurrentDays          int      `xml:"NoncurrentDays,omitempty"`
	NewerNoncurrentVersions int      `xml:"NewerNoncurrentVersions,omitempty"`

	set bool
}

// MarshalXML encodes NoncurrentVersionExpiration field into an XML form.
func (n NoncurrentVersionExpiration) MarshalXML(enc *xml.Encoder, start xml.StartElement) error {
	if !n.set {
		return nil
	}
	type wrapper NoncurrentVersionExpiration
	return enc.EncodeElement(wrapper(n), start)
}

func (n *NoncurrentVersionExpiration) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	type wrapper NoncurrentVersionExpiration
	var w wrapper
	if err := d.DecodeElement(&w, &start); err != nil {
		return err
	}
	*n = NoncurrentVersionExpiration(w)
	n.set = true
	return nil
}

// NoncurrentVersionTransition - transition actions for non-current object versions.
type NoncurrentVersionTransition struct {
	XMLName        xml.Name `xml:"NoncurrentVersionTransition"`
	NoncurrentDays int      `xml:"NoncurrentDays,omitempty"`
	StorageClass   string   `xml:"StorageClass,omitempty"`

	set bool
}

// MarshalXML encodes NoncurrentVersionTransition field into an XML form.
func (n NoncurrentVersionTransition) MarshalXML(enc *xml.Encoder, start xml.StartElement) error {
	if !n.set {
		return nil
	}
	type wrapper NoncurrentVersionTransition
	return enc.EncodeElement(wrapper(n), start)
}

func (n *NoncurrentVersionTransition) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	type wrapper NoncurrentVersionTransition
	var w wrapper
	if err := d.DecodeElement(&w, &start); err != nil {
		return err
	}
	*n = NoncurrentVersionTransition(w)
	n.set = true
	return nil
}

// AbortIncompleteMultipartUpload - abort action for incomplete multipart uploads.
type AbortIncompleteMultipartUpload struct {
	XMLName             xml.Name `xml:"AbortIncompleteMultipartUpload"`
	DaysAfterInitiation int      `xml:"DaysAfterInitiation,omitempty"`

	set bool
}

// MarshalXML encodes AbortIncompleteMultipartUpload field into an XML form.
func (a AbortIncompleteMultipartUpload) MarshalXML(enc *xml.Encoder, start xml.StartElement) error {
	if !a.set {
		return nil
	}
	type wrapper AbortIncompleteMultipartUpload
	return enc.EncodeElement(wrapper(a), start)
}

func (a *AbortIncompleteMultipartUpload) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	type wrapper AbortIncompleteMultipartUpload
	var w wrapper
	if err := d.DecodeElement(&w, &start); err != nil {
		return err
	}
	*a = AbortIncompleteMultipartUpload(w)
	a.set = true
	return nil
}
