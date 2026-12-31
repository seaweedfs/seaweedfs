package policy_engine

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// The condition keys on the retention and the legal hold that a request sets on an object:
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock-managing.html
const (
	objectLockModeKey          = "s3:object-lock-mode"
	objectLockRetainUntilKey   = "s3:object-lock-retain-until-date"
	objectLockRemainingDaysKey = "s3:object-lock-remaining-retention-days"
	objectLockLegalHoldKey     = "s3:object-lock-legal-hold"
)

// RequestObjectLock is the retention and the legal hold that a request sets on an object.
// What it does not set is empty.
type RequestObjectLock struct {
	Mode            string
	RetainUntilDate time.Time
	LegalHold       string
}

type requestObjectLockKey struct{}

// WithRequestObjectLock makes RequestConditionValues report lock as what the request sets,
// for an operation that carries it in its body.
func WithRequestObjectLock(ctx context.Context, lock RequestObjectLock) context.Context {
	return context.WithValue(ctx, requestObjectLockKey{}, lock)
}

// ObjectLockFromHeaders returns the retention and the legal hold in the headers of an
// upload. The handlers refuse a date that cannot be parsed.
func ObjectLockFromHeaders(h http.Header) RequestObjectLock {
	retainUntil, _ := time.Parse(time.RFC3339, h.Get(s3_constants.AmzObjectLockRetainUntilDate))
	return RequestObjectLock{
		Mode:            h.Get(s3_constants.AmzObjectLockMode),
		RetainUntilDate: retainUntil,
		LegalHold:       h.Get(s3_constants.AmzObjectLockLegalHold),
	}
}

// addObjectLockValues adds the values of the object lock keys for r. A request that does
// not store the headers has none: they must not satisfy a policy that the object cannot
// meet.
func addObjectLockValues(values map[string][]string, r *http.Request, now time.Time) {
	lock, inBody := r.Context().Value(requestObjectLockKey{}).(RequestObjectLock)
	if !inBody && storesObjectHeaders(r) {
		lock = ObjectLockFromHeaders(r.Header)
	}
	if lock.Mode != "" {
		values[objectLockModeKey] = []string{lock.Mode}
	}
	if !lock.RetainUntilDate.IsZero() {
		values[objectLockRetainUntilKey] = []string{lock.RetainUntilDate.UTC().Format(time.RFC3339)}
		// A part of a day counts as a day: when the request arrives, less is left than
		// the days that the client asked for. Sub does not count beyond 292 years.
		days := math.Ceil(float64(lock.RetainUntilDate.Unix()-now.Unix()) / (24 * 60 * 60))
		values[objectLockRemainingDaysKey] = []string{strconv.FormatInt(int64(days), 10)}
	}
	if lock.LegalHold != "" {
		values[objectLockLegalHoldKey] = []string{lock.LegalHold}
	}
}
