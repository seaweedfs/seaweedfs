package s3api

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const rowsDefaultChannelID = "default"

// rowIngester admits verified payloads into a table's channel and reports the
// channel. A table answers only once ingestion is enabled on it.
type rowIngester interface {
	PutRows(r *http.Request, table *s3tables.IngestTable, channelID, format string, payload []byte) (acceptedRows int64, err error)
	GetChannel(r *http.Request, table *s3tables.IngestTable, channelID string) (*s3tables.GetChannelResponse, error)
}

// rowsTarget is the table and channel a row ingestion request names.
type rowsTarget struct {
	tableARN  string
	bucket    string
	channelID string
}

func parseRowsTarget(r *http.Request) (rowsTarget, error) {
	query := r.URL.Query()
	arns := query["tableArn"]
	if len(arns) == 0 || arns[0] == "" {
		return rowsTarget{}, badRowsRequest("tableArn is required")
	}
	if len(arns) > 1 {
		return rowsTarget{}, badRowsRequest("tableArn must be given once")
	}
	bucket, _, _, err := s3tables.ParseTableFromARN(arns[0])
	if err != nil {
		return rowsTarget{}, badRowsRequest("tableArn is not a table ARN")
	}
	channelID := rowsDefaultChannelID
	if channels, ok := query["channelId"]; ok {
		if len(channels) != 1 || channels[0] != rowsDefaultChannelID {
			return rowsTarget{}, badRowsRequest("channelId must be %q", rowsDefaultChannelID)
		}
	}
	return rowsTarget{tableARN: arns[0], bucket: bucket, channelID: channelID}, nil
}

// rowsRoute authenticates and then charges the table bucket of tableArn, and a
// put to the upload limits. Authenticating an s3tables request without
// x-amz-content-sha256 buffers its body, up to bodyLimit when that is set, so
// until then the body counts in a budget of its own.
func (s3a *S3ApiServer) rowsRoute(operation, action string, bodyLimit int64, handle func(http.ResponseWriter, *http.Request, rowsTarget)) http.HandlerFunc {
	bodies := util.NewBodyBudget(8*max(bodyLimit, iamRequestBodyLimit), max(bodyLimit, iamRequestBodyLimit))
	return func(w http.ResponseWriter, r *http.Request) {
		target, err := parseRowsTarget(r)
		if err != nil {
			writeRowsError(w, operation, err)
			return
		}
		serve := s3a.AbortWhenIdentityGone(func(w http.ResponseWriter, r *http.Request) { handle(w, r, target) })
		handle := func(w http.ResponseWriter, r *http.Request, _ rowsTarget) { serve(w, r) }
		if bodyLimit > 0 {
			if !isRowsAwsChunked(r) && r.ContentLength > bodyLimit {
				writeRowsError(w, operation, badRowsRequest("%s", errRowsPayloadTooLarge))
				return
			}
			r = r.WithContext(s3_constants.SetRequestBodyLimitInContext(r.Context(), bodyLimit))
		}
		body := bodies.Wrap(w, r, s3a.ClientAddress(r))
		defer body.Release()
		r, errCode := s3a.authenticateS3TablesRequest(r)
		if body.TimedOut() {
			writeRowsError(w, operation, errRowsBodyTimeout)
			return
		}
		if errCode != s3err.ErrNone {
			writeRowsError(w, operation, rowsErrorFromS3(errCode))
			return
		}
		body.Checked()
		if action == s3_constants.ACTION_WRITE && s3a.cb.uploadLimited() {
			charged := rowsRequestCharge(r)
			if limit := s3a.option.ConcurrentUploadLimit; limit > 0 {
				charged = min(charged, max(limit/2, 1))
			}
			if errCode := s3a.cb.acquireUploadSlot(r, charged); errCode != s3err.ErrNone {
				if r.ProtoMajor == 1 {
					w.Header().Set("Connection", "close")
				}
				writeRowsError(w, operation, rowsErrorFromS3(errCode))
				return
			}
			defer s3a.cb.releaseUploadSlot(charged)
		}
		release, errCode := s3a.cb.limitBucket(target.bucket, action, rowsRequestCharge(r))
		defer release()
		if errCode != s3err.ErrNone {
			writeRowsError(w, operation, rowsErrorFromS3(errCode))
			return
		}
		body.HandOver()
		handle(w, r, target)
	}
}

func (st *S3TablesApiServer) handlePutRows(w http.ResponseWriter, r *http.Request, target rowsTarget) {
	spec, err := parseRowsPayloadHeaders(r)
	if err != nil {
		writeRowsError(w, "PutRows", err)
		return
	}
	since := st.s3a.iam.inFlightGeneration()
	table, err := st.authorizeRowsTable(r, "PutRows", target, s3tables.PutRowsActions)
	if err != nil {
		writeRowsError(w, "PutRows", err)
		return
	}
	payload, err := st.s3a.readRowsPayload(r, spec)
	if err != nil {
		writeRowsError(w, "PutRows", err)
		return
	}
	if st.s3a.iam.inFlightGeneration() != since {
		// Access changed while the rows arrived.
		if table, err = st.authorizeRowsTable(r, "PutRows", target, s3tables.PutRowsActions); err != nil {
			writeRowsError(w, "PutRows", err)
			return
		}
	}
	accepted, err := st.rows.PutRows(r, table, target.channelID, spec.format, payload)
	if err != nil {
		writeRowsError(w, "PutRows", err)
		return
	}
	writeRowsJSON(w, &s3tables.PutRowsResponse{AcceptedRows: accepted})
}

func (st *S3TablesApiServer) handleGetChannel(w http.ResponseWriter, r *http.Request, target rowsTarget) {
	table, err := st.authorizeRowsTable(r, "GetChannel", target, s3tables.GetChannelActions)
	if err != nil {
		writeRowsError(w, "GetChannel", err)
		return
	}
	channel, err := st.rows.GetChannel(r, table, target.channelID)
	if err != nil {
		writeRowsError(w, "GetChannel", err)
		return
	}
	writeRowsJSON(w, channel)
}

// authorizeRowsTable refuses with one message per operation: naming the action
// that failed would tell an existing table from a missing one, whose checks
// can fail on different actions.
func (st *S3TablesApiServer) authorizeRowsTable(r *http.Request, operation string, target rowsTarget, actions []string) (*s3tables.IngestTable, error) {
	table, err := st.handler.AuthorizeTableActions(r, st, target.tableARN, actions)
	var authErr *s3tables.AuthError
	switch {
	case err == nil:
		return table, nil
	case errors.As(err, &authErr):
		return nil, &rowsError{status: http.StatusForbidden, code: s3tables.ErrCodeAccessDeniedException,
			message: "not authorized to perform " + operation + " on this table"}
	case errors.Is(err, filer_pb.ErrNotFound):
		return nil, &rowsError{status: http.StatusNotFound, code: s3tables.ErrCodeNotFoundException, message: "table not found"}
	}
	return nil, err
}

func writeRowsJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		glog.Errorf("S3Tables: failed to encode row ingestion response: %v", err)
	}
}

// writeRowsError answers err in the S3 Tables envelope. An error that is not a
// rowsError is a server fault: it is logged and answered without its text.
func writeRowsError(w http.ResponseWriter, operation string, err error) {
	var re *rowsError
	if !errors.As(err, &re) {
		glog.Errorf("S3Tables: error handling %s: %v", operation, err)
		re = &rowsError{status: http.StatusInternalServerError, code: s3tables.ErrCodeInternalServerErrorException, message: "internal error"}
	} else {
		glog.V(1).Infof("S3Tables: %s refused (%d): %s", operation, re.status, re.message)
	}
	writeS3TablesError(w, re.status, re.code, re.message)
}
