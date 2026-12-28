package postgres

import (
	"bufio"
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	mqschema "github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/query/engine"
	"github.com/seaweedfs/seaweedfs/weed/query/sqltypes"
)

func writePgMessage(conn net.Conn, msgType byte, payload []byte) error {
	var buf []byte
	if msgType != 0 {
		buf = append(buf, msgType)
	}
	length := make([]byte, 4)
	binary.BigEndian.PutUint32(length, uint32(len(payload)+4))
	buf = append(buf, length...)
	buf = append(buf, payload...)
	_, err := conn.Write(buf)
	return err
}

func readPgMessage(r *bufio.Reader) (byte, []byte, error) {
	msgType, err := r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	length := make([]byte, 4)
	if _, err := io.ReadFull(r, length); err != nil {
		return 0, nil, err
	}
	body := make([]byte, binary.BigEndian.Uint32(length)-4)
	if _, err := io.ReadFull(r, body); err != nil {
		return 0, nil, err
	}
	return msgType, body, nil
}

// runStartup returns the message types sent after authentication and the reported parameters
func runStartup(t *testing.T, method AuthMethod, user, password string) ([]byte, map[string]string, error) {
	t.Helper()
	s := &PostgreSQLServer{config: &PostgreSQLServerConfig{
		AuthMethod:     method,
		Users:          map[string]string{"admin": "secret"},
		StartupTimeout: 5 * time.Second,
		Database:       "default",
	}}
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()
	session := &PostgreSQLSession{
		conn:       serverConn,
		reader:     bufio.NewReader(serverConn),
		writer:     bufio.NewWriter(serverConn),
		parameters: make(map[string]string),
	}

	startupErr := make(chan error, 1)
	go func() {
		startupErr <- s.handleStartup(session)
		serverConn.Close()
	}()

	clientConn.SetDeadline(time.Now().Add(5 * time.Second))
	startup := make([]byte, 4)
	binary.BigEndian.PutUint32(startup, PG_PROTOCOL_VERSION_3)
	startup = append(startup, []byte("user\x00"+user+"\x00database\x00default\x00\x00")...)
	if err := writePgMessage(clientConn, 0, startup); err != nil {
		t.Fatalf("write startup: %v", err)
	}

	reader := bufio.NewReader(clientConn)
	msgType, body, err := readPgMessage(reader)
	if err != nil || msgType != PG_RESP_AUTH_OK || len(body) < 4 {
		t.Fatalf("expected auth request, got %q %v", msgType, err)
	}
	response := password
	if method == AuthMD5 {
		inner := md5.Sum([]byte(password + user))
		response = fmt.Sprintf("md5%x", md5.Sum(append([]byte(fmt.Sprintf("%x", inner)), body[4:8]...)))
	}
	if err := writePgMessage(clientConn, PG_MSG_PASSWORD, []byte(response+"\x00")); err != nil {
		t.Fatalf("write password: %v", err)
	}

	var received []byte
	parameters := map[string]string{}
	for {
		msgType, body, err := readPgMessage(reader)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read after %q: %v", received, err)
		}
		if msgType == PG_RESP_ERROR && !strings.Contains(string(body), "\x00C28P01\x00") {
			t.Fatalf("expected SQLSTATE 28P01, got %q", body)
		}
		if msgType == PG_RESP_PARAMETER {
			name, value, _ := strings.Cut(strings.TrimSuffix(string(body), "\x00"), "\x00")
			parameters[name] = value
		}
		received = append(received, msgType)
	}
	return received, parameters, <-startupErr
}

// Drivers read booleans as t and f, and pgx's simple protocol wants to hear that backslashes in
// '...' are literal.
func TestPostgreSQLBooleansAndStringSetting(t *testing.T) {
	_, parameters, err := runStartup(t, AuthPassword, "admin", "secret")
	if err != nil || parameters["standard_conforming_strings"] != "on" {
		t.Errorf("standard_conforming_strings = %q (%v), want on", parameters["standard_conforming_strings"], err)
	}

	var sent bytes.Buffer
	session := &PostgreSQLSession{writer: bufio.NewWriter(&sent)}
	s := &PostgreSQLServer{}
	// booleans come from the engine as Bit; a string "1" is text in any column
	bit := func(v string) sqltypes.Value { return sqltypes.MakeTrusted(sqltypes.Bit, []byte(v)) }
	row := []sqltypes.Value{bit("1"), bit("0"), sqltypes.NewInt32(1), sqltypes.NULL, sqltypes.NewVarChar("1")}
	if err := s.sendDataRow(session, row, []uint32{PG_TYPE_BOOL, PG_TYPE_BOOL, PG_TYPE_INT4, PG_TYPE_BOOL, PG_TYPE_BOOL}); err != nil {
		t.Fatal(err)
	}
	want := "D\x00\x00\x00\x1e\x00\x05\x00\x00\x00\x01t\x00\x00\x00\x01f\x00\x00\x00\x011\xff\xff\xff\xff\x00\x00\x00\x011"
	if sent.String() != want {
		t.Errorf("data row %q, want %q", sent.String(), want)
	}
}

// A column is found by its name, which can be an alias of another expression, as in
// SELECT status AS active: it is bool only when its values are.
func TestBooleanColumnTypeFollowsTheValues(t *testing.T) {
	sqlEngine := engine.NewSQLEngine("127.0.0.1:1")
	boolType := &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: schema_pb.ScalarType_BOOL}}
	if err := sqlEngine.GetCatalog().RegisterTopic("db", "t", &mqschema.Schema{
		RecordType: &schema_pb.RecordType{Fields: []*schema_pb.Field{{Name: "active", Type: boolType}}},
	}); err != nil {
		t.Fatal(err)
	}
	s := &PostgreSQLServer{sqlEngine: sqlEngine}
	columnType := func(values ...sqltypes.Value) uint32 {
		result := &engine.QueryResult{Database: "db", Table: "t", Columns: []string{"active"}, Rows: [][]sqltypes.Value{{sqltypes.NULL}}}
		for _, value := range values {
			result.Rows = append(result.Rows, []sqltypes.Value{value})
		}
		return s.getPostgreSQLTypeFromSchema(result, "active", 0)
	}
	if got := columnType(sqltypes.MakeTrusted(sqltypes.Bit, []byte("1"))); got != PG_TYPE_BOOL {
		t.Errorf("a boolean column has type %d, want bool", got)
	}
	if got := columnType(sqltypes.NewVarChar("1"), sqltypes.NewVarChar("retired")); got != PG_TYPE_TEXT {
		t.Errorf("a column of strings has type %d, want text", got)
	}
	mixed := []sqltypes.Value{sqltypes.MakeTrusted(sqltypes.Bit, []byte("1")), sqltypes.NewInt32(2)}
	if got := columnType(mixed...); got != PG_TYPE_TEXT {
		t.Errorf("a column of a boolean and a number has type %d, want text", got)
	}
	rows := [][]sqltypes.Value{{sqltypes.NULL}, {mixed[0]}, {mixed[1]}}
	if got := s.getPostgreSQLTypeFromData([]string{"renamed"}, rows, 0); got != PG_TYPE_TEXT {
		t.Errorf("a column without a schema field, of a boolean and a number, has type %d, want text", got)
	}
}

func TestStartupRejectsFailedAuthentication(t *testing.T) {
	cases := []struct {
		name     string
		method   AuthMethod
		user     string
		password string
	}{
		{"password wrong", AuthPassword, "admin", "wrong"},
		{"password unknown user", AuthPassword, "nobody", "secret"},
		{"md5 wrong", AuthMD5, "admin", "wrong"},
		{"md5 unknown user", AuthMD5, "nobody", "secret"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			received, _, err := runStartup(t, tc.method, tc.user, tc.password)
			if err == nil {
				t.Fatalf("startup succeeded after failed authentication, server sent %q", received)
			}
			if string(received) != string([]byte{PG_RESP_ERROR}) {
				t.Fatalf("expected only an error response, got %q", received)
			}
		})
	}
}

func TestStartupAcceptsValidPassword(t *testing.T) {
	for _, method := range []AuthMethod{AuthPassword, AuthMD5} {
		received, _, err := runStartup(t, method, "admin", "secret")
		if err != nil {
			t.Fatalf("method %d: startup failed: %v", method, err)
		}
		if len(received) == 0 || received[len(received)-1] != PG_RESP_READY {
			t.Fatalf("method %d: expected ReadyForQuery last, got %q", method, received)
		}
	}
}

func TestStartListensOnAnIPv6Address(t *testing.T) {
	probe, err := net.Listen("tcp", "[::1]:0")
	if err != nil {
		t.Skipf("no IPv6 loopback: %v", err)
	}
	port := probe.Addr().(*net.TCPAddr).Port
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}

	server, err := NewPostgreSQLServer(&PostgreSQLServerConfig{Host: "::1", Port: port}, "127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	server.Stop()
}
