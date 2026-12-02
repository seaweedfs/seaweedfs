package durable

// FormatLevel is the cluster format level the provider's current
// assignment carries (0 or 1): the level its holder's snapshot deletes
// run their HEAD writes at.
func (p *DurableProvider) FormatLevel() uint8 {
	return attachFormatLevel(p.view.Projection().FormatLevel)
}
