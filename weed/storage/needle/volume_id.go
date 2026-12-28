package needle

import (
	"strconv"
)

type VolumeId uint32

func NewVolumeId(vid string) (VolumeId, error) {
	volumeId, err := strconv.ParseUint(vid, 10, 32)
	if err != nil {
		return 0, err
	}
	return VolumeId(volumeId), nil
}
func (vid VolumeId) String() string {
	return strconv.FormatUint(uint64(vid), 10)
}
func (vid VolumeId) Next() VolumeId {
	return VolumeId(uint32(vid) + 1)
}
