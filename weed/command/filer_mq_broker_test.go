package command

import "testing"

func TestFilerS3MqBrokerFlagDefaults(t *testing.T) {
	for name, want := range map[string]string{
		"s3":                "false",
		"s3.mq.broker":      "true",
		"s3.mq.broker.port": "17777",
	} {
		flag := cmdFiler.Flag.Lookup(name)
		if flag == nil {
			t.Fatalf("weed filer does not expose -%s", name)
		}
		if flag.DefValue != want {
			t.Errorf("-%s default = %q, want %q", name, flag.DefValue, want)
		}
	}
}

func TestFilerRunsMqBrokerOnlyBesideS3(t *testing.T) {
	oldS3, oldBroker := *filerStartS3, *filerStartS3MqBroker
	defer func() { *filerStartS3, *filerStartS3MqBroker = oldS3, oldBroker }()
	for _, tc := range []struct {
		name       string
		s3, broker bool
		want       bool
	}{
		{"-s3", true, true, true},
		{"-s3 -s3.mq.broker=false", true, false, false},
		{"no -s3", false, true, false},
	} {
		*filerStartS3, *filerStartS3MqBroker = tc.s3, tc.broker
		if got := filerRunsMqBrokerBesideS3(); got != tc.want {
			t.Errorf("%s: runs broker %v, want %v", tc.name, got, tc.want)
		}
	}
}
