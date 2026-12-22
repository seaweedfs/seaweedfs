package shell

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"path"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3bucket"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func init() {
	Commands = append(Commands, &commandS3BucketAdopt{})
}

type commandS3BucketAdopt struct {
}

func (c *commandS3BucketAdopt) Name() string {
	return "s3.bucket.adopt"
}

func (c *commandS3BucketAdopt) Help() string {
	return `turn an existing directory into an S3 bucket, keeping its files and storage settings

	# show what would change
	s3.bucket.adopt -dir=/mydata
	# move /mydata to /buckets/mybucket
	s3.bucket.adopt -dir=/mydata -name=mybucket -apply
	# the clients wrote with their own collection, e.g. weed mount -collection=mycollection
	s3.bucket.adopt -dir=/mydata -collection=mycollection -apply

	The directory moves under the filer's buckets folder and becomes a bucket.
	No file data is copied, but every entry under the directory is moved, so
	this takes longer the more files it holds. Stop the clients that write to
	the directory first, and afterwards point mounts at the bucket, e.g.
	weed mount -filer.path=/buckets/mybucket.

	New S3 writes to a bucket go to a collection named after the bucket. The
	adopted bucket gets a filer.conf rule that keeps them in the directory's
	collection: -collection if given, otherwise the collection the directory's
	path rules or the filer's -collection assign to it. The rule also carries
	the directory's other path settings, and rules under the directory move
	with it. Rules above the bucket, such as one for the buckets folder, also
	apply to it; the command lists the settings they change.

	Deleting the bucket later deletes its collection with every file in it,
	also files other directories wrote there, unless the filer's -collection
	or a path rule outside the bucket uses that collection. In a filer group,
	S3 writes always go to the collection <filerGroup>_<bucket>.

	Use s3.bucket.owner to give the bucket an owner.
`
}

func (c *commandS3BucketAdopt) HasTag(CommandTag) bool {
	return false
}

func (c *commandS3BucketAdopt) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	adoptCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	dir := adoptCommand.String("dir", "", "the directory to turn into a bucket")
	bucketName := adoptCommand.String("name", "", "bucket name, defaults to the directory name")
	collection := adoptCommand.String("collection", "", "collection for new writes to the bucket, defaults to the directory's current one")
	apply := adoptCommand.Bool("apply", false, "move the directory and update filer.conf")
	if err = adoptCommand.Parse(args); err != nil {
		return err
	}

	if *dir == "" {
		return fmt.Errorf("empty -dir")
	}
	dirPath, err := commandEnv.parseUrl(*dir)
	if err != nil {
		return err
	}
	source := util.FullPath(path.Clean(dirPath))
	name := *bucketName
	if name == "" {
		name = source.Name()
	}
	if err = s3bucket.VerifyS3BucketName(name); err != nil {
		return err
	}
	if *collection == CollectionDefault {
		return fmt.Errorf("a bucket cannot write to the collection with no name")
	}

	ctx := context.Background()
	var conf *filer_pb.GetFilerConfigurationResponse
	var sourceInode uint64
	parent, base := source.DirAndName()
	err = commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
		if conf, err = client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{}); err != nil {
			return fmt.Errorf("get filer configuration: %w", err)
		}
		if util.IsEqualOrUnder(string(source), conf.DirBuckets) || util.IsEqualOrUnder(conf.DirBuckets, string(source)) {
			return fmt.Errorf("%s overlaps the buckets folder %s", source, conf.DirBuckets)
		}
		if util.IsEqualOrUnder(string(source), filer.DirectoryEtcRoot) {
			return fmt.Errorf("%s holds filer configuration", source)
		}
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: parent, Name: base})
		if err != nil {
			return fmt.Errorf("lookup %s: %w", source, err)
		}
		if !resp.Entry.IsDirectory {
			return fmt.Errorf("%s is not a directory", source)
		}
		sourceInode = resp.Entry.Attributes.GetInode()
		_, err = filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: conf.DirBuckets, Name: name})
		if err == nil {
			return fmt.Errorf("bucket %s already exists", name)
		}
		if !errors.Is(err, filer_pb.ErrNotFound) {
			return fmt.Errorf("lookup bucket %s: %w", name, err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	fc, err := filer.ReadFilerConf(commandEnv.FilerAddress(), commandEnv.option.GrpcDialOption, commandEnv.MasterClient, commandEnv.option.FilerTokenSource)
	if err != nil {
		return err
	}
	oldPrefix := string(source) + "/"
	newPrefix := conf.DirBuckets + "/" + name + "/"
	target := util.NewFullPath(conf.DirBuckets, name)
	fmt.Fprintf(writer, "move %s => %s\n", source, target)

	bucketRule := filer.ClonePathConf(fc.MatchStorageRule(oldPrefix))
	bucketRule.LocationPrefix = newPrefix
	bucketRule.Collection = util.Nvl(*collection, bucketRule.Collection, conf.Collection)

	var oldPrefixes []string
	var newRules []*filer_pb.FilerConf_PathConf
	for _, rule := range fc.ToProto().Locations {
		if rule.LocationPrefix == string(source) {
			fmt.Fprintf(writer, "path rule %s stays: without a trailing slash it also matches other paths starting with %s\n", rule.LocationPrefix, source)
		}
		if !strings.HasPrefix(rule.LocationPrefix, oldPrefix) {
			continue
		}
		oldPrefixes = append(oldPrefixes, rule.LocationPrefix)
		if rule.LocationPrefix == oldPrefix {
			continue
		}
		moved := filer.ClonePathConf(rule)
		moved.LocationPrefix = newPrefix + strings.TrimPrefix(rule.LocationPrefix, oldPrefix)
		newRules = append(newRules, moved)
		fmt.Fprintf(writer, "move path rule %s => %s\n", rule.LocationPrefix, moved.LocationPrefix)
	}
	if !proto.Equal(bucketRule, &filer_pb.FilerConf_PathConf{LocationPrefix: newPrefix}) {
		newRules = append(newRules, bucketRule)
	}
	previous := make(map[string]*filer_pb.FilerConf_PathConf)
	for _, rule := range newRules {
		if prev, found := fc.GetLocationConf(rule.LocationPrefix); found {
			previous[rule.LocationPrefix] = filer.ClonePathConf(prev)
		}
		fc.AddLocationConf(rule)
	}
	if changes := pathConfChanges(bucketRule, fc.MatchStorageRule(newPrefix)); len(changes) > 0 {
		fmt.Fprintf(writer, "other path rules change new writes to the bucket: %s\n", strings.Join(changes, ", "))
	}

	switch {
	case conf.FilerGroup != "":
		fmt.Fprintf(writer, "new S3 writes go to collection %s_%s, as for every bucket in filer group %s\n", conf.FilerGroup, name, conf.FilerGroup)
	case bucketRule.Collection == "":
		fmt.Fprintf(writer, "new S3 writes go to collection %s, pass -collection to keep them with the existing files\n", name)
	default:
		fmt.Fprintf(writer, "new writes go to collection %s\n", bucketRule.Collection)
		var buckets []string
		if err = filer_pb.List(ctx, commandEnv, conf.DirBuckets, "", func(entry *filer_pb.Entry, isLast bool) error {
			if entry.IsDirectory && !strings.HasPrefix(entry.Name, ".") {
				buckets = append(buckets, entry.Name)
			}
			return nil
		}, "", false, math.MaxUint32); err != nil {
			return fmt.Errorf("list buckets: %w", err)
		}
		if !collectionUsedOutside(fc, bucketRule.Collection, conf, oldPrefix, newPrefix, buckets) {
			fmt.Fprintf(writer, "deleting bucket %s will delete collection %s, including files other directories wrote to it\n", name, bucketRule.Collection)
		}
	}

	infoAboutSimulationMode(writer, *apply, "-apply")
	if !*apply {
		return nil
	}

	if len(newRules) > 0 {
		if err = saveFilerConf(commandEnv, fc); err != nil {
			return fmt.Errorf("save filer.conf: %w", err)
		}
	}
	err = commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
			OldDirectory:       parent,
			OldName:            base,
			NewDirectory:       conf.DirBuckets,
			NewName:            name,
			FailIfTargetExists: true,
		})
		return err
	})
	if err != nil {
		err = fmt.Errorf("move %s => %s: %w", source, target, err)
		var moved *filer_pb.Entry
		lookupErr := commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: conf.DirBuckets, Name: name})
			if err == nil {
				moved = resp.Entry
			}
			return err
		})
		switch {
		case lookupErr != nil && !errors.Is(lookupErr, filer_pb.ErrNotFound):
			return fmt.Errorf("%w; look up %s: %v; its path rules stay in filer.conf", err, target, lookupErr)
		case moved != nil && moved.Attributes.GetInode() == sourceInode:
			return fmt.Errorf("%w; only part of %s moved, move the rest into %s with fs.mv", err, source, target)
		}
		if len(newRules) == 0 {
			return err
		}
		if undoErr := updateFilerConf(commandEnv, func(fc *filer.FilerConf) {
			for _, rule := range newRules {
				if prev, found := previous[rule.LocationPrefix]; found {
					fc.SetLocationConf(prev)
				} else {
					fc.DeleteLocationConf(rule.LocationPrefix)
				}
			}
		}); undoErr != nil {
			return fmt.Errorf("%w; remove the path rules under %s with fs.configure -delete: %v", err, newPrefix, undoErr)
		}
		return err
	}
	if len(oldPrefixes) > 0 {
		if err = updateFilerConf(commandEnv, func(fc *filer.FilerConf) {
			for _, prefix := range oldPrefixes {
				fc.DeleteLocationConf(prefix)
			}
		}); err != nil {
			return fmt.Errorf("moved %s => %s, but remove its old path rules %s with fs.configure -delete: %w", source, target, strings.Join(oldPrefixes, " "), err)
		}
	}

	fmt.Fprintf(writer, "adopted %s as bucket %s, mount it with -filer.path=%s\n", source, name, target)
	return nil
}

// collectionUsedOutside reports whether something other than the bucket
// still writes to collection once the rules under oldPrefix are gone, which
// keeps a bucket delete from dropping it.
func collectionUsedOutside(fc *filer.FilerConf, collection string, conf *filer_pb.GetFilerConfigurationResponse, oldPrefix, bucketPrefix string, buckets []string) bool {
	if collection == conf.Collection {
		return true
	}
	for _, bucket := range buckets {
		if util.Nvl(fc.MatchStorageRule(conf.DirBuckets+"/"+bucket+"/").Collection, bucket) == collection {
			return true
		}
	}
	for _, rule := range fc.ToProto().Locations {
		prefix := strings.TrimSuffix(rule.LocationPrefix, "/") + "/"
		if strings.HasPrefix(rule.LocationPrefix, oldPrefix) || strings.HasPrefix(prefix, bucketPrefix) {
			continue
		}
		if fc.MatchStorageRule(prefix).Collection == collection {
			return true
		}
	}
	return false
}

// pathConfChanges lists the settings that differ from one rule to the other.
func pathConfChanges(from, to *filer_pb.FilerConf_PathConf) (changes []string) {
	a, b := from.ProtoReflect(), to.ProtoReflect()
	fields := a.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		field := fields.Get(i)
		if field.Name() == "location_prefix" || a.Get(field).Equal(b.Get(field)) {
			continue
		}
		format := "%s %v => %v"
		if field.Kind() == protoreflect.StringKind {
			format = "%s %q => %q"
		}
		changes = append(changes, fmt.Sprintf(format, field.Name(), a.Get(field), b.Get(field)))
	}
	return changes
}

// updateFilerConf applies update to the current filer.conf and saves it.
func updateFilerConf(commandEnv *CommandEnv, update func(fc *filer.FilerConf)) error {
	fc, err := filer.ReadFilerConf(commandEnv.FilerAddress(), commandEnv.option.GrpcDialOption, commandEnv.MasterClient, commandEnv.option.FilerTokenSource)
	if err != nil {
		return err
	}
	update(fc)
	return saveFilerConf(commandEnv, fc)
}

func saveFilerConf(commandEnv *CommandEnv, fc *filer.FilerConf) error {
	var buf bytes.Buffer
	if err := fc.ToText(&buf); err != nil {
		return err
	}
	return commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return filer.SaveInsideFiler(context.Background(), client, filer.DirectoryEtcSeaweedFS, filer.FilerConfName, buf.Bytes())
	})
}
