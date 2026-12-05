package durable

// FormatLevel is the cluster format level the provider's current
// assignment carries (0 or 1): the level its holder's snapshot deletes
// run their HEAD writes at.
func (p *DurableProvider) FormatLevel() uint8 {
	return attachFormatLevel(p.view.Projection().FormatLevel)
}

// liveFormatLevel is the level a chunk layer's HEAD write reads, inside a
// capture: it must take no lock a capture could wait behind, so it reads
// the level without building the projection (which takes the replica
// adapter's lock) when the view can (FormatLevelNow, the host's own view);
// another view answers through its projection.
func (p *DurableProvider) liveFormatLevel() uint8 {
	if v, ok := p.view.(interface{ FormatLevelNow() uint32 }); ok {
		return attachFormatLevel(v.FormatLevelNow())
	}
	return p.FormatLevel()
}
