package shell

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
)

func init() {
	Commands = append(Commands, &commandS3TablesIngestEnable{}, &commandS3TablesIngestDisable{}, &commandS3TablesIngestStatus{})
}

// s3TablesIngestTablePath resolves -table, a table ARN or bucket/namespace/name,
// to the table's catalog entry path.
func s3TablesIngestTablePath(table string) (string, error) {
	if table == "" {
		return "", fmt.Errorf("-table is required")
	}
	if strings.HasPrefix(table, "arn:") {
		bucket, namespace, name, err := s3tables.ParseTableFromARN(table)
		if err != nil {
			return "", err
		}
		return s3tables.GetTablePath(bucket, namespace, name), nil
	}
	parts := strings.Split(strings.Trim(table, "/"), "/")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", fmt.Errorf("-table %q is neither a table ARN nor bucket/namespace/name", table)
	}
	return s3tables.GetTablePath(parts[0], parts[1], parts[2]), nil
}

type commandS3TablesIngestEnable struct{}

func (c *commandS3TablesIngestEnable) Name() string { return "s3tables.ingest.enable" }

func (c *commandS3TablesIngestEnable) Help() string {
	return `enable row ingestion (PutRows) on an Iceberg table

	s3tables.ingest.enable -table <table ARN | bucket/namespace/name> [-replication 001] [-ringCapacity 256]

	Creates the table's channel and marks the table so every write of it must
	name the table lock. Refused unless every filer the master lists enforces
	the lock-required mark, and unless the filers share one store. Enabling a
	disabled table reopens its channel where it stopped.
`
}

func (c *commandS3TablesIngestEnable) HasTag(CommandTag) bool { return false }

func (c *commandS3TablesIngestEnable) Do(args []string, commandEnv *CommandEnv, writer io.Writer) error {
	cmd := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	table := cmd.String("table", "", "table ARN or bucket/namespace/name")
	replication := cmd.String("replication", "", "replication of the buffered batches; empty takes the cluster default")
	ringCapacity := cmd.Int("ringCapacity", 0, "batch references the channel entry holds before paging; 0 takes the default")
	if err := cmd.Parse(args); err != nil {
		return err
	}
	tablePath, err := s3TablesIngestTablePath(*table)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	return withFilerClient(commandEnv, func(client filer_pb.SeaweedFilerClient) error {
		t, err := rowchannel.Enable(ctx, client, tablePath, rowchannel.EnableOptions{
			Limits:           rowchannel.Limits{RingCapacity: *ringCapacity},
			Replication:      *replication,
			GrpcDialOption:   commandEnv.GrpcDialOption(),
			FilerTokenSource: commandEnv.option.FilerTokenSource,
		})
		if err != nil {
			return err
		}
		fmt.Fprintf(writer, "row ingestion enabled on %s: channel %s\n", tablePath, t.Root())
		return nil
	})
}

type commandS3TablesIngestDisable struct{}

func (c *commandS3TablesIngestDisable) Name() string { return "s3tables.ingest.disable" }

func (c *commandS3TablesIngestDisable) Help() string {
	return `disable row ingestion on a table

	s3tables.ingest.disable -table <table ARN | bucket/namespace/name> [-timeout 5m]

	Closes admission, waits up to -timeout for the row-ingest worker to commit
	every admitted row, then removes the table's lock-required mark. With rows
	still pending admission reopens and the command fails; run it again once
	the worker has caught up.
`
}

func (c *commandS3TablesIngestDisable) HasTag(CommandTag) bool { return false }

func (c *commandS3TablesIngestDisable) Do(args []string, commandEnv *CommandEnv, writer io.Writer) error {
	cmd := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	table := cmd.String("table", "", "table ARN or bucket/namespace/name")
	timeout := cmd.Duration("timeout", 5*time.Minute, "how long to wait for admitted rows to be committed")
	if err := cmd.Parse(args); err != nil {
		return err
	}
	tablePath, err := s3TablesIngestTablePath(*table)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout+time.Minute)
	defer cancel()
	return withFilerClient(commandEnv, func(client filer_pb.SeaweedFilerClient) error {
		if err := rowchannel.Disable(ctx, client, tablePath, "weed shell", *timeout); err != nil {
			return err
		}
		fmt.Fprintf(writer, "row ingestion disabled on %s\n", tablePath)
		return nil
	})
}

type commandS3TablesIngestStatus struct{}

func (c *commandS3TablesIngestStatus) Name() string { return "s3tables.ingest.status" }

func (c *commandS3TablesIngestStatus) Help() string {
	return `show a table's row ingestion: fence, committed watermark and channel

	s3tables.ingest.status -table <table ARN | bucket/namespace/name>
`
}

func (c *commandS3TablesIngestStatus) HasTag(CommandTag) bool { return false }

func (c *commandS3TablesIngestStatus) Do(args []string, commandEnv *CommandEnv, writer io.Writer) error {
	cmd := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	table := cmd.String("table", "", "table ARN or bucket/namespace/name")
	if err := cmd.Parse(args); err != nil {
		return err
	}
	tablePath, err := s3TablesIngestTablePath(*table)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return withFilerClient(commandEnv, func(client filer_pb.SeaweedFilerClient) error {
		status, err := rowchannel.ReadStatus(ctx, client, tablePath)
		if err != nil {
			return err
		}
		if status.Table.TableUUID == "" {
			fmt.Fprintf(writer, "%s: row ingestion was never enabled\n", tablePath)
			return nil
		}
		fmt.Fprint(writer, status.String())
		return nil
	})
}
