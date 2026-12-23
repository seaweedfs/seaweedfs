package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type cutPollTransport func(*http.Request) (*http.Response, error)

func (f cutPollTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func cutPollReply(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}
func installCutPollTransport(t *testing.T, f cutPollTransport) {
	t.Helper()
	old := chunkHTTPClient
	chunkHTTPClient = &http.Client{Transport: f}
	t.Cleanup(func() { chunkHTTPClient = old })
}
func TestCutCLIStartsOnceThenOnlyPollsTheReturnedID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		posts, polls := 0, 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPost {
				posts++
				var admission map[string]any
				if err := json.NewDecoder(r.Body).Decode(&admission); err != nil || admission["observe"] != nil {
					t.Errorf("unexpected observe opt-in: %v err=%v", admission, err)
				}
				if posts > 1 {
					return cutPollReply(503, `{"apiVersion":1,"code":"cut_busy","retryable":true}`), nil
				}
				return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"server-cut","sequence":1}`), nil
			}
			if r.Method != http.MethodGet || r.URL.Path != "/chunk/cut" || r.URL.Query().Get("cutID") != "server-cut" || r.URL.Query().Get("volumeID") != "v1" {
				t.Errorf("not a read-only poll of the admitted cut: %s %s", r.Method, r.URL)
			}
			polls++
			return cutPollReply(200, `{"apiVersion":1,"volumeID":"v1","cutID":"server-cut","cutLSN":16,"headGen":4}`), nil
		})
		code, out, errOut := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", time.Now().Add(2*time.Minute).Format(time.RFC3339Nano))
		if code != 0 || posts != 1 || polls != 1 || !strings.Contains(out, `"cutLSN":16`) || !strings.Contains(errOut, "server-cut") {
			t.Fatalf("code=%d posts=%d polls=%d out=%s stderr=%s", code, posts, polls, out, errOut)
		}
	})
}
func TestCutCLIRestartLosesTheHandleWithoutClaimingFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		posts, polls := 0, 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPost {
				posts++
				return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"before-restart","sequence":1}`), nil
			}
			polls++
			return cutPollReply(404, `{"apiVersion":1,"code":"unknown_cut_id","cutID":"before-restart","retryable":false}`), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
		if code != chunkExitUnknown || posts != 1 || polls != 1 || !strings.Contains(out, `"code":"outcome_unknown"`) || strings.Contains(out, "cut_stalled") {
			t.Fatalf("code=%d posts=%d polls=%d out=%s", code, posts, polls, out)
		}
	})
}
func TestCutCLIBusyIsDistinctAndDoesNotStartAnotherCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			calls++
			return cutPollReply(503, `{"apiVersion":1,"code":"cut_busy","cutID":"other-cut","retryable":true}`), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
		if code != chunkExitCutBusy || calls != 1 || !strings.Contains(out, `"code":"cut_busy"`) {
			t.Fatalf("code=%d calls=%d out=%s", code, calls, out)
		}
	})
}

func TestCutCLISettlementUnknownEndsWithoutRepostingOrWaitingAnotherWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			calls++
			if calls == 1 {
				return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"settling","sequence":1}`), nil
			}
			if r.Method != http.MethodGet || r.URL.Query().Get("cutID") != "settling" {
				t.Errorf("settlement was restarted: %s %s", r.Method, r.URL)
			}
			return cutPollReply(503, `{"apiVersion":1,"code":"outcome_unknown","cutID":"settling","retryable":true}`), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
		if code != chunkExitUnknown || calls != 2 || time.Since(start) >= time.Second || !strings.Contains(out, `"code":"outcome_unknown"`) {
			t.Fatalf("code=%d calls=%d elapsed=%s out=%s", code, calls, time.Since(start), out)
		}
	})
}
func TestCutCLIAdmissionRedirectCannotReplayThePost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			calls++
			if calls > 1 {
				return cutPollReply(503, `{"apiVersion":1,"code":"cut_busy","cutID":"own-cut","retryable":true}`), nil
			}
			resp := cutPollReply(http.StatusTemporaryRedirect, "")
			resp.Header.Set("Location", "/redirected")
			return resp, nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
		if calls != 1 || code != chunkExitUnknown || !strings.Contains(out, `"code":"unsupported_api_version"`) {
			t.Fatalf("admission replayed across redirect: code=%d calls=%d out=%s", code, calls, out)
		}
	})
}
func TestCutCLIProgressingFor46MinutesPollsOneCutID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		id := "holder-cut"
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			calls++
			if calls == 1 && r.Method != http.MethodPost || calls > 1 && (r.Method != http.MethodGet || r.URL.Query().Get("cutID") != id) {
				t.Errorf("cut was restarted or polled with another identity: %s %s", r.Method, r.URL)
			}
			select {
			case <-time.After(50 * time.Second):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			if calls == 56 {
				return cutPollReply(200, `{"apiVersion":1,"volumeID":"v1","cutID":"holder-cut","cutLSN":16,"headGen":4}`), nil
			}
			return cutPollReply(202, fmt.Sprintf(`{"apiVersion":1,"code":"in_progress","cutID":%q,"sequence":%d}`, id, calls)), nil
		})
		code, out, errOut := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
		if code != 0 || !strings.Contains(out, `"cutLSN":16`) || calls != 56 || time.Since(start) < 46*time.Minute || !strings.Contains(errOut, id) {
			t.Fatalf("progressing default cut: code=%d calls=%d elapsed=%s out=%s stderr=%s", code, calls, time.Since(start), out, errOut)
		}
	})
}
func TestCutCLIUnchangedSequenceCannotRenewItsWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			select {
			case <-time.After(10 * time.Second):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"same","sequence":1}`), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
		if code != 3 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) < 75*time.Second || time.Since(start) > 76*time.Second {
			t.Fatalf("fixed sequence renewed silence: code=%d elapsed=%s out=%s", code, time.Since(start), out)
		}
	})
}
func TestCutCLIAbsoluteDeadlineEndsAProgressingCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			select {
			case <-time.After(20 * time.Second):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			calls++
			return cutPollReply(202, fmt.Sprintf(`{"apiVersion":1,"code":"in_progress","cutID":"same","sequence":%d}`, calls)), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
		if code != 3 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) != 3*time.Minute {
			t.Fatalf("absolute deadline lost: code=%d elapsed=%s out=%s", code, time.Since(start), out)
		}
	})
}
func TestCutCLIUnansweredRequestEndsUnknownWithinItsOwnWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			calls++
			<-r.Context().Done()
			return nil, r.Context().Err()
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
		if code != 3 || calls != 1 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) != 65*time.Second {
			t.Fatalf("silent request: code=%d elapsed=%s out=%s", code, time.Since(start), out)
		}
	})
}

func TestCutCLIForeignSequenceCannotRenewItsWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		n := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPost {
				return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"same","sequence":0}`), nil
			}
			select {
			case <-time.After(10 * time.Second):
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			n++
			return cutPollReply(202, fmt.Sprintf(`{"apiVersion":1,"code":"in_progress","cutID":"foreign","sequence":%d}`, n)), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
		if code != 3 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) != 65*time.Second {
			t.Fatalf("foreign cut renewed silence: code=%d elapsed=%s out=%s", code, time.Since(start), out)
		}
	})
}
func TestCutCLIStalledAnswerIsAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			return cutPollReply(503, `{"apiVersion":1,"code":"cut_stalled","message":"upload stopped","retryable":true}`), nil
		})
		code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
		if code != 1 || !strings.Contains(out, `"code":"cut_stalled"`) {
			t.Fatalf("terminal stall code=%d out=%s", code, out)
		}
	})
}

func TestCutCLIForeignTerminalCannotSettleThisObservation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"success", 200, `{"apiVersion":1,"volumeID":"v1","cutID":"foreign","cutLSN":16,"headGen":4}`},
		{"stalled", 503, `{"apiVersion":1,"code":"cut_stalled","cutID":"foreign","retryable":true}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
					if r.Method == http.MethodPost {
						return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"same","sequence":0}`), nil
					}
					select {
					case <-time.After(10 * time.Second):
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
					return cutPollReply(tc.status, tc.body), nil
				})
				code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", start.Add(3*time.Minute).Format(time.RFC3339Nano))
				if code != 3 || !strings.Contains(out, `"code":"outcome_unknown"`) || time.Since(start) != 65*time.Second {
					t.Fatalf("foreign terminal settled observation: code=%d elapsed=%s out=%s", code, time.Since(start), out)
				}
			})
		})
	}
}

func TestCutCLIRejectsUnrepresentableDeadlinesBeforeAdmission(t *testing.T) {
	for _, deadline := range []string{"0001-01-01T00:00:00Z", "1600-01-01T00:00:00Z", "2500-01-01T00:00:00Z"} {
		t.Run(deadline, func(t *testing.T) {
			calls := 0
			installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
				calls++
				return cutPollReply(200, `{"apiVersion":1,"volumeID":"v1","cutLSN":1,"headGen":1}`), nil
			})
			code, _, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", deadline)
			if code != 2 || calls != 0 {
				t.Fatalf("deadline %s: code=%d calls=%d", deadline, code, calls)
			}
		})
	}
}

func TestCutCLISequenceUsesStrictHighWater(t *testing.T) {
	for _, final := range []uint64{5, 6} {
		t.Run(fmt.Sprint(final), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				calls := 0
				installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
					calls++
					if calls == 1 {
						return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"same","sequence":5}`), nil
					}
					select {
					case <-time.After(25 * time.Second):
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
					seq := uint64(4)
					if calls >= 3 {
						seq = final
					}
					if calls == 4 {
						return cutPollReply(200, `{"apiVersion":1,"volumeID":"v1","cutID":"same","cutLSN":1,"headGen":1}`), nil
					}
					return cutPollReply(202, fmt.Sprintf(`{"apiVersion":1,"code":"in_progress","cutID":"same","sequence":%d}`, seq)), nil
				})
				code, _, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
				if final == 5 && (code != chunkExitUnknown || time.Since(start) != 65*time.Second) {
					t.Fatalf("5->4->5 renewed: code=%d elapsed=%s", code, time.Since(start))
				}
				if final == 6 && code != 0 {
					t.Fatalf("5->4->6 did not renew: code=%d elapsed=%s", code, time.Since(start))
				}
			})
		})
	}
}

type stalledCutPollBody struct {
	ctx    context.Context
	closed *bool
}

func (b stalledCutPollBody) Read([]byte) (int, error) { <-b.ctx.Done(); return 0, b.ctx.Err() }
func (b stalledCutPollBody) Close() error             { *b.closed = true; return nil }
func TestCutCLIAdmittedPollCancellation(t *testing.T) {
	for _, bodyStall := range []bool{false, true} {
		t.Run(fmt.Sprint(bodyStall), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				calls := 0
				closed := false
				installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
					calls++
					if calls == 1 {
						return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"same","sequence":1}`), nil
					}
					if r.Method != http.MethodGet {
						t.Errorf("admitted request is %s", r.Method)
					}
					if bodyStall {
						resp := cutPollReply(202, "")
						resp.Body = stalledCutPollBody{r.Context(), &closed}
						return resp, nil
					}
					<-r.Context().Done()
					return nil, r.Context().Err()
				})
				code, _, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
				if code != chunkExitUnknown || calls != 2 || time.Since(start) != 65*time.Second || bodyStall && !closed {
					t.Fatalf("code=%d calls=%d elapsed=%s closed=%v", code, calls, time.Since(start), closed)
				}
			})
		})
	}
}

func TestCutCLILegacyTerminalAnswerNeedsNoPolling(t *testing.T) {
	calls := 0
	installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
		calls++
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body["observe"] != nil {
			t.Errorf("unexpected opt-in: %v err=%v", body, err)
		}
		return cutPollReply(200, `{"volumeID":"v1","cutLSN":7,"headGen":3}`), nil
	})
	code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
	if code != 0 || calls != 1 || !strings.Contains(out, `"cutLSN":7`) {
		t.Fatalf("code=%d calls=%d out=%s", code, calls, out)
	}
}

func TestCutCLINewerClientAcceptsOwnAndOneOlderHolder(t *testing.T) {
	for _, version := range []int{0, 1} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			calls := 0
			installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
				calls++
				var request map[string]any
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request["apiVersion"] != nil {
					t.Errorf("client sent a negotiation version: %v err=%v", request, err)
				}
				return cutPollReply(200, fmt.Sprintf(`{"apiVersion":%d,"volumeID":"v1","cutLSN":7,"headGen":3}`, version)), nil
			})
			code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
			if code != 0 || calls != 1 {
				t.Fatalf("version=%d code=%d calls=%d out=%s", version, code, calls, out)
			}
		})
	}
}

func TestCutCLIOlderClientRefusesNewerHolder(t *testing.T) {
	for _, version := range []int{2, 99} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			calls := 0
			installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != http.MethodPost {
					t.Errorf("unsupported holder must not be polled: %s", r.Method)
				}
				return cutPollReply(202, fmt.Sprintf(`{"apiVersion":%d,"code":"in_progress","cutID":"new-version","sequence":1}`, version)), nil
			})
			code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
			answer := chunkErrorOut(t, out)
			if code != chunkExitUnknown || calls != 1 || answer.Code != "unsupported_api_version" || !strings.Contains(answer.Message, fmt.Sprintf("server cut API version %d", version)) || !strings.Contains(answer.Message, "CLI version 1") {
				t.Fatalf("version=%d code=%d calls=%d out=%s", version, code, calls, out)
			}
		})
	}
}

func TestCutCLIUnsupportedVersionNeverStartsAnotherCut(t *testing.T) {
	for _, tc := range []struct {
		name, version string
		status        int
		admitted      bool
	}{
		{"future terminal", `99`, 200, false},
		{"missing progress", ``, 202, false},
		{"null", `null`, 202, false},
		{"string", `"1"`, 202, false},
		{"negative", `-1`, 202, false},
		{"missing poll", ``, 202, true},
		{"unversioned terminal poll", ``, 200, true},
		{"unsupported refusal before admission", `99`, 409, false},
		{"unsupported refusal after admission", `99`, 409, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls, posts := 0, 0
			installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method == http.MethodPost {
					posts++
				}
				if tc.admitted && calls == 1 {
					return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"one-cut","sequence":1}`), nil
				}
				fields := `"volumeID":"v1","cutLSN":7,"headGen":3,"code":"in_progress","cutID":"one-cut","sequence":2`
				if tc.version != "" {
					fields = `"apiVersion":` + tc.version + `,` + fields
				}
				return cutPollReply(tc.status, `{`+fields+`}`), nil
			})
			code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
			answer := chunkErrorOut(t, out)
			wantCalls := 1
			if tc.admitted {
				wantCalls = 2
			}
			wantExit := chunkExitUnknown
			if code != wantExit || posts != 1 || calls != wantCalls || answer.Code != "unsupported_api_version" || !strings.Contains(answer.Message, "CLI version 1") || !strings.Contains(answer.Message, "cut outcome not established") {
				t.Fatalf("code=%d posts=%d calls=%d out=%s", code, posts, calls, out)
			}
		})
	}
}

func TestCutCLIInvalidUnversionedInitialTerminalAnswerIsUnknown(t *testing.T) {
	for _, tc := range []struct{ name, raw string }{
		{"missing frontier", `{"volumeID":"v1","headGen":3}`},
		{"missing generation", `{"volumeID":"v1","cutLSN":7}`},
		{"wrong volume", `{"volumeID":"other","cutLSN":7,"headGen":3}`},
		{"unexpected handle", `{"volumeID":"v1","cutID":"one-cut","cutLSN":7,"headGen":3}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			posts, calls := 0, 0
			installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method == http.MethodPost {
					posts++
				}
				return cutPollReply(200, tc.raw), nil
			})
			code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
			answer := chunkErrorOut(t, out)
			if code != chunkExitUnknown || calls != 1 || posts != 1 || answer.Code != "unsupported_api_version" || !strings.Contains(answer.Message, "cut outcome not established") {
				t.Fatalf("code=%d calls=%d posts=%d out=%s", code, calls, posts, out)
			}
		})
	}
}

func TestCutCLIUnsupportedInitialErrorNeverProvesNonAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, raw string
		status    int
	}{
		{"missing version terminal", `{"code":"outcome_unknown","cutID":"finished-before-reply","retryable":true}`, 503},
		{"future version terminal", `{"apiVersion":99,"code":"outcome_unknown","cutID":"finished-before-reply","retryable":true}`, 503},
		{"forwarded gateway error", `{"code":"bad_gateway"}`, 502},
		{"untrusted admission refusal", `{"apiVersion":99,"code":"not_primary"}`, 409},
	} {
		t.Run(tc.name, func(t *testing.T) {
			posts, calls := 0, 0
			installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method == http.MethodPost {
					posts++
				}
				return cutPollReply(tc.status, tc.raw), nil
			})
			code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
			answer := chunkErrorOut(t, out)
			if code != chunkExitUnknown || calls != 1 || posts != 1 || answer.Code != "unsupported_api_version" || !strings.Contains(answer.Message, "cut outcome not established") {
				t.Fatalf("code=%d calls=%d posts=%d out=%s", code, calls, posts, out)
			}
		})
	}
}

func TestCutCLISupportedAdmissionRefusalStillFails(t *testing.T) {
	calls := 0
	installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
		calls++
		return cutPollReply(409, `{"apiVersion":1,"code":"not_primary","message":"not admitted","retryable":false}`), nil
	})
	code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
	answer := chunkErrorOut(t, out)
	if code != chunkExitFailed || calls != 1 || answer.Code != "not_primary" {
		t.Fatalf("code=%d calls=%d out=%s", code, calls, out)
	}
}

func TestCutCLIFullStoreAnswerKeepsItsFailureClass(t *testing.T) {
	for _, admitted := range []bool{false, true} {
		t.Run(fmt.Sprintf("admitted=%v", admitted), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				posts, polls := 0, 0
				installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
					if r.Method == http.MethodPost {
						posts++
						if admitted {
							return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"full-cut","sequence":1}`), nil
						}
					} else {
						polls++
						if r.URL.Query().Get("cutID") != "full-cut" {
							t.Errorf("changed cut identity: %s", r.URL.String())
						}
					}
					id := ""
					if admitted {
						id = "full-cut"
					}
					return cutPollReply(503, fmt.Sprintf(`{"apiVersion":1,"code":"remote_full","cutID":%q,"message":"add capacity","retryable":true}`, id)), nil
				})
				code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
				wantPolls := 0
				if admitted {
					wantPolls = 1
				}
				if code != 1 || !strings.Contains(out, `"code":"remote_full"`) || !strings.Contains(out, `"retryable":true`) || posts != 1 || polls != wantPolls {
					t.Fatalf("full store not terminal: exit=%d posts=%d polls=%d body=%s", code, posts, polls, out)
				}
			})
		})
	}
}

// A store_not_synced answer (the named volume's upload refused for a rule
// that does not fsync) is terminal for the command, as remote_full is: the
// typed code and its retryable flag, at the admission or at the poll.
func TestCutCLIStoreNotSyncedAnswerIsTerminal(t *testing.T) {
	for _, admitted := range []bool{false, true} {
		t.Run(fmt.Sprintf("admitted=%v", admitted), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				posts, polls := 0, 0
				installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
					if r.Method == http.MethodPost {
						posts++
						if admitted {
							return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"sync-cut","sequence":1}`), nil
						}
					} else {
						polls++
					}
					id := ""
					if admitted {
						id = "sync-cut"
					}
					return cutPollReply(503, fmt.Sprintf(`{"apiVersion":1,"code":"store_not_synced","cutID":%q,"message":"set the rule","retryable":true}`, id)), nil
				})
				code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
				wantPolls := 0
				if admitted {
					wantPolls = 1
				}
				if code != 1 || !strings.Contains(out, `"code":"store_not_synced"`) || posts != 1 || polls != wantPolls {
					t.Fatalf("store_not_synced not terminal: exit=%d posts=%d polls=%d body=%s", code, posts, polls, out)
				}
			})
		})
	}
}
