package command

import "testing"

func TestFilerS3MqBrokerFlagDefaults(t *testing.T) {
	for name, want := range map[string]string{
		"s3":                "false",
		"s3.mq.broker":      "false",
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
	for _, tc := range mqBrokerDefaultCases {
		t.Run("-s3 "+tc.name, func(t *testing.T) {
			withMqBrokerTLS(t, tc.tls)
			*filerStartS3, *filerStartS3MqBroker = true, tc.value
			if got := filerRunsMqBrokerBesideS3(tc.passed); got != tc.want {
				t.Errorf("runs broker %v, want %v", got, tc.want)
			}
		})
	}
	t.Run("no -s3", func(t *testing.T) {
		withMqBrokerTLS(t, true)
		*filerStartS3, *filerStartS3MqBroker = false, true
		if filerRunsMqBrokerBesideS3(true) {
			t.Error("broker started without the S3 gateway")
		}
	})
}
