package shell

import (
	"bytes"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type Case struct {
	args   []string
	result string
}

var (
	TestCases = []*Case{
		//add circuit breaker config for global
		{
			args: strings.Split("-global -type Count -actions Read,Write -values 500,200", " "),
			result: `{
				"global": {
					"enabled": true,
					"actions": {
						"Read:Count": "500",
						"Write:Count": "200"
					}
				}
			}`,
		},

		//disable global config
		{
			args: strings.Split("-global -disable", " "),
			result: `{
				"global": {
					"actions": {
						"Read:Count": "500",
						"Write:Count": "200"
					}
				}
			}`,
		},

		//add circuit breaker config for buckets x,y,z
		{
			args: strings.Split("-buckets x,y,z -type Count -actions Read,Write -values 200,100", " "),
			result: `{
				"global": {
					"actions": {
						"Read:Count": "500",
						"Write:Count": "200"
					}
				},
				"buckets": {
					"x": {
						"enabled": true,
						"actions": {
							"Read:Count": "200",
							"Write:Count": "100"
						}
					},
					"y": {
						"enabled": true,
						"actions": {
							"Read:Count": "200",
							"Write:Count": "100"
						}
					},
					"z": {
						"enabled": true,
						"actions": {
							"Read:Count": "200",
							"Write:Count": "100"
						}
					}
				}
			}`,
		},

		//disable circuit breaker config of x
		{
			args: strings.Split("-buckets x -disable", " "),
			result: `{
			  "global": {
				"actions": {
				  "Read:Count": "500",
				  "Write:Count": "200"
				}
			  },
			  "buckets": {
				"x": {
				  "actions": {
					"Read:Count": "200",
					"Write:Count": "100"
				  }
				},
				"y": {
				  "enabled": true,
				  "actions": {
					"Read:Count": "200",
					"Write:Count": "100"
				  }
				},
				"z": {
				  "enabled": true,
				  "actions": {
					"Read:Count": "200",
					"Write:Count": "100"
				  }
				}
			  }
			}`,
		},

		//delete circuit breaker config of x
		{
			args: strings.Split("-buckets x -delete", " "),
			result: `{
			  "global": {
				"actions": {
				  "Read:Count": "500",
				  "Write:Count": "200"
				}
			  },
			  "buckets": {
				"y": {
				  "enabled": true,
				  "actions": {
					"Read:Count": "200",
					"Write:Count": "100"
				  }
				},
				"z": {
				  "enabled": true,
				  "actions": {
					"Read:Count": "200",
					"Write:Count": "100"
				  }
				}
			  }
			}`,
		},

		//configure the circuit breaker for the size of the uploaded file for bucket x,y
		{
			args: strings.Split("-buckets x,y -type MB -actions Write -values 1024", " "),
			result: `{
			  "global": {
				"actions": {
				  "Read:Count": "500",
				  "Write:Count": "200"
				}
			  },
			  "buckets": {
				"x": {
				  "enabled": true,
				  "actions": {
					"Write:MB": "1073741824"
				  }
				},
				"y": {
				  "enabled": true,
				  "actions": {
					"Read:Count": "200",
					"Write:Count": "100",
					"Write:MB": "1073741824"
				  }
				},
				"z": {
				  "enabled": true,
				  "actions": {
					"Read:Count": "200",
					"Write:Count": "100"
				  }
				}
			  }
			}`,
		},

		//delete the circuit breaker configuration for the size of the uploaded file of bucket x,y
		{
			args: strings.Split("-buckets x,y -type MB -actions Write -delete", " "),
			result: `{
			  "global": {
				"actions": {
				  "Read:Count": "500",
				  "Write:Count": "200"
				}
			  },
			  "buckets": {
				"x": {
				  "enabled": true
				},
				"y": {
				  "enabled": true,
				  "actions": {
					"Read:Count": "200",
					"Write:Count": "100"
				  }
				},
				"z": {
				  "enabled": true,
				  "actions": {
					"Read:Count": "200",
					"Write:Count": "100"
				  }
				}
			  }
			}`,
		},

		//enable global circuit breaker config (without -disable flag)
		{
			args: strings.Split("-global", " "),
			result: `{
			  "global": {
				"enabled": true,
				"actions": {
				  "Read:Count": "500",
				  "Write:Count": "200"
				}
			  },
			  "buckets": {
				"x": {
				  "enabled": true
				},
				"y": {
				  "enabled": true,
				  "actions": {
					"Read:Count": "200",
					"Write:Count": "100"
				  }
				},
				"z": {
				  "enabled": true,
				  "actions": {
					"Read:Count": "200",
					"Write:Count": "100"
				  }
				}
			  }
			}`,
		},

		//clear all circuit breaker config
		{
			args: strings.Split("-delete", " "),
			result: `{
			
			}`,
		},
	}
)

func TestCircuitBreakerShell(t *testing.T) {
	var writeBuf bytes.Buffer
	cmd := &commandS3CircuitBreaker{}
	originalLoadConfig := LoadConfig
	t.Cleanup(func() { LoadConfig = originalLoadConfig })
	LoadConfig = func(commandEnv *CommandEnv, dir string, file string, buf *bytes.Buffer) error {
		_, err := buf.Write(withoutSimulationNote(writeBuf.Bytes()))
		if err != nil {
			return err
		}
		writeBuf.Reset()
		return nil
	}

	for i, tc := range TestCases {
		err := cmd.Do(tc.args, nil, &writeBuf)
		if err != nil {
			t.Fatal(err)
		}

		// Compare as configs: the command writes default fields such as
		// "enabled": false that the expected JSON leaves out.
		actual := &s3_pb.S3CircuitBreakerConfig{}
		if err := filer.ParseS3ConfigurationFromBytes(withoutSimulationNote(writeBuf.Bytes()), actual); err != nil {
			t.Fatalf("case %d %v: parse output: %v", i, tc.args, err)
		}
		// Strict parsing, so a misspelled field in the expected JSON fails.
		expect := &s3_pb.S3CircuitBreakerConfig{}
		if err := protojson.Unmarshal([]byte(tc.result), expect); err != nil {
			t.Fatalf("case %d: parse expected result: %v", i, err)
		}
		if !proto.Equal(actual, expect) {
			t.Fatalf("case %d %v:\ngot  %v\nwant %v", i, tc.args, actual, expect)
		}
	}
}

// withoutSimulationNote cuts off the note printed after the configuration.
func withoutSimulationNote(out []byte) []byte {
	config, _, _ := bytes.Cut(out, []byte("Running in simulation mode."))
	return config
}

func TestCircuitBreakerShellSaysWhenNothingIsSaved(t *testing.T) {
	originalLoadConfig := LoadConfig
	t.Cleanup(func() { LoadConfig = originalLoadConfig })
	LoadConfig = func(*CommandEnv, string, string, *bytes.Buffer) error { return nil }

	for _, tt := range []struct {
		args string
		note bool
	}{
		{"-global -type Count -actions Read -values 1", true},
		{"-global -delete", true},
		{"", false},
	} {
		var out bytes.Buffer
		if err := (&commandS3CircuitBreaker{}).Do(strings.Fields(tt.args), nil, &out); err != nil {
			t.Fatal(err)
		}
		if got := strings.Contains(out.String(), "Running in simulation mode"); got != tt.note {
			t.Errorf("%q: simulation note printed %v, want %v", tt.args, got, tt.note)
		}
	}
}

func TestCircuitBreakerShellDeleteActions(t *testing.T) {
	const before = `{
		"global": {"enabled": true, "actions": {"Read:Count": "1", "Read:MB": "2", "Write:Count": "3"}},
		"buckets": {"x": {"enabled": true, "actions": {"Read:Count": "4", "Write:Count": "5"}}}
	}`
	originalLoadConfig := LoadConfig
	t.Cleanup(func() { LoadConfig = originalLoadConfig })
	LoadConfig = func(commandEnv *CommandEnv, dir string, file string, buf *bytes.Buffer) error {
		_, err := buf.WriteString(before)
		return err
	}

	for _, tt := range []struct {
		args    string
		result  string
		wantErr bool
	}{
		{
			args: "-global -delete -actions Read -type Count",
			result: `{
				"global": {"enabled": true, "actions": {"Read:MB": "2", "Write:Count": "3"}},
				"buckets": {"x": {"enabled": true, "actions": {"Read:Count": "4", "Write:Count": "5"}}}
			}`,
		},
		{
			args: "-buckets x -delete -actions Read -type Count",
			result: `{
				"global": {"enabled": true, "actions": {"Read:Count": "1", "Read:MB": "2", "Write:Count": "3"}},
				"buckets": {"x": {"enabled": true, "actions": {"Write:Count": "5"}}}
			}`,
		},
		{
			args: "-global -buckets x -delete -actions Read -type Count",
			result: `{
				"global": {"enabled": true, "actions": {"Read:MB": "2", "Write:Count": "3"}},
				"buckets": {"x": {"enabled": true, "actions": {"Write:Count": "5"}}}
			}`,
		},
		{
			// without -actions, the limits of that type and no others
			args: "-delete -type Count",
			result: `{
				"global": {"enabled": true, "actions": {"Read:MB": "2"}},
				"buckets": {"x": {"enabled": true}}
			}`,
		},
		{args: "-delete -type count", wantErr: true},
		{args: "-global -delete -actions Read", wantErr: true},
		{args: "-buckets x -delete -actions Read", wantErr: true},
		{args: "-delete -actions Read -type count", wantErr: true},
	} {
		t.Run(tt.args, func(t *testing.T) {
			var out bytes.Buffer
			err := (&commandS3CircuitBreaker{}).Do(strings.Split(tt.args, " "), nil, &out)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("no error, wrote %s", out.String())
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			actual, expect := &s3_pb.S3CircuitBreakerConfig{}, &s3_pb.S3CircuitBreakerConfig{}
			if err := filer.ParseS3ConfigurationFromBytes(withoutSimulationNote(out.Bytes()), actual); err != nil {
				t.Fatalf("parse output: %v", err)
			}
			if err := protojson.Unmarshal([]byte(tt.result), expect); err != nil {
				t.Fatalf("parse expected result: %v", err)
			}
			if !proto.Equal(actual, expect) {
				t.Errorf("got  %v\nwant %v", actual, expect)
			}
		})
	}
}
