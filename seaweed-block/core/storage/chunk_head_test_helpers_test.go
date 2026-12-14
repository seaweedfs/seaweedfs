package storage

// setHeadChunkForTest replaces one chunk's reference in the layer's HEAD, as
// a HEAD install would: in the ref table on the v1.1 format, else the map.
func setHeadChunkForTest(l *chunkLayerImpl, idx uint64, ref chunkRef) {
	if l.refs != nil {
		_ = l.refs.Set(idx, ref)
		return
	}
	l.head.Chunks[idx] = ref
}
