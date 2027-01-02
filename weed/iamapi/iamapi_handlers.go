package iamapi

import (
	"bytes"
	"net/http"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func newErrorResponse(errCode string, errMsg string, requestID string) ErrorResponse {
	errorResp := ErrorResponse{}
	errorResp.Error.Type = "Sender"
	errorResp.Error.Code = &errCode
	errorResp.Error.Message = &errMsg
	errorResp.SetRequestId(requestID)
	return errorResp
}

func writeIamErrorResponse(w http.ResponseWriter, r *http.Request, reqID string, iamError *IamError) {
	if iamError == nil {
		glog.Errorf("writeIamErrorResponse called with nil error")
		internalResp := newErrorResponse(iam.ErrCodeServiceFailureException, "Internal server error", reqID)
		s3err.WriteXMLResponse(w, r, http.StatusInternalServerError, internalResp)
		return
	}

	errCode := iamError.Code
	errMsg := iamError.Error.Error()
	glog.Errorf("Response %+v", errMsg)

	errorResp := newErrorResponse(errCode, errMsg, reqID)
	internalErrorResponse := newErrorResponse(iam.ErrCodeServiceFailureException, "Internal server error", reqID)
	internalErrorResponse.Error.Type = "Receiver"

	switch errCode {
	case iam.ErrCodeNoSuchEntityException:
		s3err.WriteXMLResponse(w, r, http.StatusNotFound, errorResp)
	case iam.ErrCodeMalformedPolicyDocumentException, iam.ErrCodeInvalidInputException, iam.ErrCodeUnmodifiableEntityException, "ValidationError":
		s3err.WriteXMLResponse(w, r, http.StatusBadRequest, errorResp)
	case "InvalidClientTokenId", "AccessDenied":
		s3err.WriteXMLResponse(w, r, http.StatusForbidden, errorResp)
	case iam.ErrCodeDeleteConflictException, iam.ErrCodeEntityAlreadyExistsException, iam.ErrCodeConcurrentModificationException:
		s3err.WriteXMLResponse(w, r, http.StatusConflict, errorResp)
	case iam.ErrCodeServiceFailureException:
		// We do not want to expose internal server error to the client
		s3err.WriteXMLResponse(w, r, http.StatusInternalServerError, internalErrorResponse)
	default:
		s3err.WriteXMLResponse(w, r, http.StatusInternalServerError, internalErrorResponse)
	}
}

// heldResponse keeps a response until send writes it.
type heldResponse struct {
	http.ResponseWriter
	status int
	body   bytes.Buffer
}

// Unwrap lets an http.ResponseController set the deadlines of the connection.
func (h *heldResponse) Unwrap() http.ResponseWriter { return h.ResponseWriter }

func (h *heldResponse) WriteHeader(status int) { h.status = status }

func (h *heldResponse) Write(b []byte) (int, error) { return h.body.Write(b) }

// Flush does nothing, since there is nothing to flush before send.
func (h *heldResponse) Flush() {}

func (h *heldResponse) send() {
	if h.status == 0 {
		return // a panic comes through
	}
	h.ResponseWriter.WriteHeader(h.status)
	if _, err := h.ResponseWriter.Write(h.body.Bytes()); err != nil {
		glog.V(1).Infof("write err: %v", err)
	}
}
