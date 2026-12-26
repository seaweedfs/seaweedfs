package layout

// NewNamedReader returns a Reader of the named volume id under base, the
// directory of NamedObjectsDir: every named volume's objects are there under
// its full id, so the path is the identity and no VOLUME is read.
func NewNamedReader(base string, id VolumeID, fetch Fetch) (*Reader, error) {
	vol, err := NamedObjectVolume(id)
	if err != nil {
		return nil, err
	}
	r, err := NewReader(base, vol, fetch)
	if err != nil {
		return nil, err
	}
	r.named = true
	return r, nil
}
