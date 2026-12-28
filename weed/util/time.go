package util

import (
	"time"
)

// GetNextDayTsNano returns the next UTC midnight for the filer's daily log directories.
func GetNextDayTsNano(curTs int64) int64 {
	curTime := time.Unix(0, curTs).UTC()
	nextDay := curTime.AddDate(0, 0, 1).Truncate(24 * time.Hour)
	nextDayNano := nextDay.UnixNano()

	return nextDayNano
}
