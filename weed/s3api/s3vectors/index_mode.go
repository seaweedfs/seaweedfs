package s3vectors

import (
	"fmt"
	"net/http"
)

// checkIndexMode accepts only ENHANCED, the mode every index already runs in.
func checkIndexMode(field, mode string) error {
	switch mode {
	case indexModeEnhanced:
		return nil
	case "":
		return fmt.Errorf("%s is required", field)
	default:
		return fmt.Errorf("%s %q is not supported: every index uses %s", field, mode, indexModeEnhanced)
	}
}

func (s *Server) handleUpdateIndexMode(w http.ResponseWriter, r *http.Request) {
	var req UpdateIndexModeRequest
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
		return
	}
	arns, err := s.resolveIndexARNs(req.VectorBucketName, req.VectorBucketArn, req.IndexName, req.IndexArn)
	if err != nil {
		writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
		return
	}
	if err := checkIndexMode("indexMode", req.IndexMode); err != nil {
		writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
		return
	}
	if _, err := s.authorizeVector(r.Context(), r, "s3vectors:UpdateIndexMode", arns.bucket, arns.index); err != nil {
		catalogErr(w, err)
		return
	}
	if _, err := s.indexRecord(r.Context(), arns.bucket, arns.index); err != nil {
		catalogErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, &UpdateIndexModeResponse{})
}

func (s *Server) handlePutVectorBucketDefaultIndexMode(w http.ResponseWriter, r *http.Request) {
	var req PutVectorBucketDefaultIndexModeRequest
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
		return
	}
	arns, err := s.bucketARNs(req.VectorBucketName, req.VectorBucketArn)
	if err != nil {
		writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
		return
	}
	if err := checkIndexMode("defaultIndexMode", req.DefaultIndexMode); err != nil {
		writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
		return
	}
	if _, err := s.authorizeVector(r.Context(), r, "s3vectors:PutVectorBucketDefaultIndexMode", arns.bucket, ""); err != nil {
		catalogErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, &PutVectorBucketDefaultIndexModeResponse{})
}
