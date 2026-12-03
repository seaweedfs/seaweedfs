package hbase

import (
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tsuna/gohbase"
	"github.com/tsuna/gohbase/hrpc"
)

type deleteFolderScanner struct {
	rows   []string
	endErr error
	closed bool
}

func (s *deleteFolderScanner) Next() (*hrpc.Result, error) {
	if len(s.rows) == 0 {
		return nil, s.endErr
	}
	row := s.rows[0]
	s.rows = s.rows[1:]
	return &hrpc.Result{Cells: []*hrpc.Cell{{Row: []byte(row)}}}, nil
}

func (s *deleteFolderScanner) Close() error {
	s.closed = true
	return nil
}

type deleteFolderClient struct {
	gohbase.Client
	scanner   *deleteFolderScanner
	deleteErr error
	attempted []string
}

func (c *deleteFolderClient) Scan(*hrpc.Scan) hrpc.Scanner { return c.scanner }

func (c *deleteFolderClient) Delete(m *hrpc.Mutate) (*hrpc.Result, error) {
	c.attempted = append(c.attempted, string(m.Key()))
	return nil, c.deleteErr
}

func TestDeleteFolderChildren(t *testing.T) {
	scanErr := errors.New("scan failed")
	deleteErr := errors.New("delete failed")
	for _, tc := range []struct {
		name      string
		rows      []string
		endErr    error
		deleteErr error
		wantErr   error
	}{
		{name: "EOF", rows: []string{"/dir/a"}, endErr: io.EOF},
		{name: "prefix boundary", rows: []string{"/dir/a", "/other/b"}, endErr: scanErr},
		{name: "scan error after a row", rows: []string{"/dir/a"}, endErr: scanErr, wantErr: scanErr},
		{name: "row delete error", rows: []string{"/dir/a", "/dir/b"}, endErr: io.EOF, deleteErr: deleteErr, wantErr: deleteErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scanner := &deleteFolderScanner{rows: tc.rows, endErr: tc.endErr}
			client := &deleteFolderClient{scanner: scanner, deleteErr: tc.deleteErr}
			store := &HbaseStore{Client: client, table: []byte("filemeta"), cfMetaDir: "meta"}

			err := store.DeleteFolderChildren(t.Context(), "/dir")
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, []string{"/dir/a"}, client.attempted)
			require.True(t, scanner.closed)
		})
	}
}
