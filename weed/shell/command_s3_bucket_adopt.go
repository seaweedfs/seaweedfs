package shell

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"path"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3bucket"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/encoding/protojson"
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

	If the command stops before it is done, run it again with the same flags:
	it moves what is left of the directory and finishes the filer.conf
	changes. A filer store with transactions, such as the SQL stores, moves
	the whole directory or nothing. leveldb3 does not: there the bucket has a
	db of its own.

	New S3 writes to a bucket go to a collection named after the bucket. The
	adopted bucket gets a filer.conf rule that keeps them in the directory's
	collection: -collection if given, otherwise the collection the directory's
	path rules or the filer's -collection assign to it. The rule also carries
	the directory's other path settings, and rules under the directory move
	with it. Rules above the bucket, such as one for the buckets folder, also
	apply to it; the command lists the settings they change. WORM path rules
	keep protecting the files through mounts and the filer, but S3 requests do
	not enforce them.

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
	var sourceEntry, targetEntry *filer_pb.Entry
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
		if sourceEntry, err = lookupEntryIfExists(ctx, client, source); err != nil {
			return fmt.Errorf("lookup %s: %w", source, err)
		}
		if sourceEntry != nil && !sourceEntry.IsDirectory {
			return fmt.Errorf("%s is not a directory", source)
		}
		if targetEntry, err = lookupEntryIfExists(ctx, client, util.NewFullPath(conf.DirBuckets, name)); err != nil {
			return fmt.Errorf("lookup bucket %s: %w", name, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	target := util.NewFullPath(conf.DirBuckets, name)
	switch {
	case sourceEntry == nil && targetEntry == nil:
		return fmt.Errorf("lookup %s: %w", source, filer_pb.ErrNotFound)
	case sourceEntry != nil && targetEntry != nil && !sameMovedEntry(sourceEntry, targetEntry, source, target):
		return fmt.Errorf("bucket %s already exists", name)
	}

	fc, err := filer.ReadFilerConf(commandEnv.FilerAddress(), commandEnv.option.GrpcDialOption, commandEnv.MasterClient, commandEnv.option.FilerTokenSource)
	if err != nil {
		return err
	}
	oldPrefix := string(source) + "/"
	newPrefix := conf.DirBuckets + "/" + name + "/"

	bucketRule := filer.ClonePathConf(fc.MatchStorageRule(oldPrefix))
	bucketRule.LocationPrefix = newPrefix
	bucketRule.Collection = util.Nvl(*collection, bucketRule.Collection, conf.Collection)

	var oldPrefixes []string
	planned := make(map[string]*filer_pb.FilerConf_PathConf)
	var newRules []*filer_pb.FilerConf_PathConf
	for _, rule := range fc.ToProto().Locations {
		if rule.LocationPrefix == string(source) {
			fmt.Fprintf(writer, "path rule %s stays: without a trailing slash it also matches other paths starting with %s\n", rule.LocationPrefix, source)
		}
		if !strings.HasPrefix(rule.LocationPrefix, oldPrefix) {
			continue
		}
		oldPrefixes = append(oldPrefixes, rule.LocationPrefix)
		planned[rule.LocationPrefix] = filer.ClonePathConf(rule)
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
	rulesSaved := true
	for _, rule := range newRules {
		prev, found := fc.GetLocationConf(rule.LocationPrefix)
		if found {
			prev = filer.ClonePathConf(prev)
			previous[rule.LocationPrefix] = prev
		}
		fc.AddLocationConf(rule)
		merged, _ := fc.GetLocationConf(rule.LocationPrefix)
		rulesSaved = rulesSaved && found && proto.Equal(prev, merged)
	}
	switch {
	case sourceEntry == nil && (len(oldPrefixes) == 0 || !rulesSaved || !targetEntry.IsDirectory):
		return fmt.Errorf("lookup %s: %w", source, filer_pb.ErrNotFound)
	case sourceEntry == nil:
		fmt.Fprintf(writer, "%s already moved to %s, its old path rules are left\n", source, target)
	case targetEntry != nil:
		fmt.Fprintf(writer, "move the rest of %s => %s, an earlier run moved part of it\n", source, target)
	default:
		fmt.Fprintf(writer, "move %s => %s\n", source, target)
	}
	if changes := pathConfChanges(bucketRule, fc.MatchStorageRule(newPrefix)); len(changes) > 0 {
		fmt.Fprintf(writer, "other path rules change new writes to the bucket: %s\n", strings.Join(changes, ", "))
	}
	shortened, retained := wormRulesMoved(fc, oldPrefix, newPrefix)
	if len(shortened) > 0 {
		return wormShortenedError(shortened)
	}
	if len(retained) > 0 {
		fmt.Fprintf(writer, "S3 requests do not enforce the WORM path rules of the files moved to %s: an S3 client allowed to delete objects or the bucket can delete them\n", strings.Join(retained, " "))
	}

	bucketCollection := fc.MatchStorageRule(newPrefix).Collection
	switch {
	case conf.FilerGroup != "":
		fmt.Fprintf(writer, "new S3 writes go to collection %s_%s, as for every bucket in filer group %s\n", conf.FilerGroup, name, conf.FilerGroup)
	case bucketCollection == "":
		fmt.Fprintf(writer, "new S3 writes go to collection %s, pass -collection to keep them with the existing files\n", name)
	default:
		fmt.Fprintf(writer, "new writes go to collection %s\n", bucketCollection)
		var buckets []string
		if err = filer_pb.List(ctx, commandEnv, conf.DirBuckets, "", func(entry *filer_pb.Entry, isLast bool) error {
			if entry.IsDirectory && !strings.HasPrefix(entry.Name, ".") {
				buckets = append(buckets, entry.Name)
			}
			return nil
		}, "", false, math.MaxUint32); err != nil {
			return fmt.Errorf("list buckets: %w", err)
		}
		if !collectionUsedOutside(fc, bucketCollection, conf, oldPrefix, newPrefix, buckets) {
			fmt.Fprintf(writer, "deleting bucket %s will delete collection %s, including files other directories wrote to it\n", name, bucketCollection)
		}
	}

	infoAboutSimulationMode(writer, *apply, "-apply")
	if !*apply {
		return nil
	}

	saved := make(map[string]*filer_pb.FilerConf_PathConf)
	if !rulesSaved {
		if err = updateFilerConf(commandEnv, func(fc *filer.FilerConf) error {
			previous = make(map[string]*filer_pb.FilerConf_PathConf)
			for _, rule := range newRules {
				if prev, found := fc.GetLocationConf(rule.LocationPrefix); found {
					previous[rule.LocationPrefix] = filer.ClonePathConf(prev)
				}
				fc.AddLocationConf(rule)
				merged, _ := fc.GetLocationConf(rule.LocationPrefix)
				saved[rule.LocationPrefix] = filer.ClonePathConf(merged)
			}
			// rules saved since the check above are kept, so check again what is saved
			if shortened, _ := wormRulesMoved(fc, oldPrefix, newPrefix); len(shortened) > 0 {
				return wormShortenedError(shortened)
			}
			return nil
		}); err != nil {
			return fmt.Errorf("save filer.conf: %w", err)
		}
	}
	err = commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		switch {
		case sourceEntry == nil:
			return nil
		case targetEntry != nil:
			return moveRest(ctx, client, source, target)
		}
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
		lookupErr := commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
			moved, err = lookupEntryIfExists(ctx, client, target)
			return err
		})
		switch {
		case lookupErr != nil:
			return fmt.Errorf("%w; look up %s: %v; its path rules stay in filer.conf", err, target, lookupErr)
		case moved != nil && sameMovedEntry(sourceEntry, moved, source, target):
			return fmt.Errorf("%w; only part of %s moved, run the command again to move the rest", err, source)
		}
		if rulesSaved {
			return err
		}
		var changed []string
		if undoErr := updateFilerConf(commandEnv, func(fc *filer.FilerConf) error {
			changed = nil
			for _, rule := range newRules {
				if current, found := fc.GetLocationConf(rule.LocationPrefix); !found || !proto.Equal(current, saved[rule.LocationPrefix]) {
					changed = append(changed, rule.LocationPrefix)
				} else if prev, found := previous[rule.LocationPrefix]; found {
					fc.SetLocationConf(prev)
				} else {
					fc.DeleteLocationConf(rule.LocationPrefix)
				}
			}
			return nil
		}); undoErr != nil {
			return fmt.Errorf("%w; undo the path rules still as saved under %s by hand: %s: %v", err, newPrefix, undoSteps(newRules, previous, changed), undoErr)
		}
		if len(changed) > 0 {
			return fmt.Errorf("%w; path rules %s changed since they were saved and are left", err, strings.Join(changed, " "))
		}
		return err
	}
	if len(oldPrefixes) > 0 {
		var changed []string
		if err = updateFilerConf(commandEnv, func(fc *filer.FilerConf) error {
			changed = nil
			for _, prefix := range oldPrefixes {
				if current, found := fc.GetLocationConf(prefix); found && !proto.Equal(current, planned[prefix]) {
					changed = append(changed, prefix)
				} else {
					fc.DeleteLocationConf(prefix)
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("moved %s => %s, but its old path rules %s are left, run the command again to remove them: %w", source, target, strings.Join(oldPrefixes, " "), err)
		}
		if len(changed) > 0 {
			return fmt.Errorf("moved %s => %s, but its old path rules %s changed since they were copied under %s and are left: compare them with fs.configure and remove them with -delete", source, target, strings.Join(changed, " "), newPrefix)
		}
	}

	fmt.Fprintf(writer, "adopted %s as bucket %s, mount it with -filer.path=%s\n", source, name, target)
	return nil
}

// undoSteps tells how to put back the rules an adoption saved: the ones it
// added go, the ones it merged into get their earlier settings again, and the
// ones changed since stay.
func undoSteps(newRules []*filer_pb.FilerConf_PathConf, previous map[string]*filer_pb.FilerConf_PathConf, changed []string) string {
	steps := make([]string, 0, len(newRules))
	for _, rule := range newRules {
		prefix := rule.LocationPrefix
		if slices.Contains(changed, prefix) {
			steps = append(steps, fmt.Sprintf("leave %s, changed since", prefix))
		} else if prev, found := previous[prefix]; found {
			// fs.configure merges into an existing rule, so it cannot unset a field
			text, _ := protojson.Marshal(prev)
			steps = append(steps, fmt.Sprintf("remove %s with fs.configure -delete and add back %s", prefix, text))
		} else {
			steps = append(steps, fmt.Sprintf("remove %s with fs.configure -delete", prefix))
		}
	}
	return strings.Join(steps, "; ")
}

func lookupEntryIfExists(ctx context.Context, client filer_pb.SeaweedFilerClient, p util.FullPath) (*filer_pb.Entry, error) {
	dir, name := p.DirAndName()
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return resp.Entry, nil
}

// sameMovedEntry reports whether moved at movedPath is source as a rename
// stores it under its new name: with source's attributes, and an inode derived
// from the old path, or by an older filer from the new one, where source had
// none.
func sameMovedEntry(source, moved *filer_pb.Entry, sourcePath, movedPath util.FullPath) bool {
	if source.IsDirectory != moved.IsDirectory || source.Attributes.GetCrtime() != moved.Attributes.GetCrtime() {
		return false
	}
	if inode := moved.Attributes.GetInode(); inode != source.Attributes.GetInode() {
		if source.Attributes.GetInode() != 0 ||
			inode != sourcePath.AsInode(source.Attributes.GetCrtime()) && inode != movedPath.AsInode(source.Attributes.GetCrtime()) {
			return false
		}
	}
	return source.IsDirectory || proto.Equal(
		&filer_pb.Entry{Chunks: source.Chunks, Content: source.Content, HardLinkId: source.HardLinkId, RemoteEntry: source.RemoteEntry},
		&filer_pb.Entry{Chunks: moved.Chunks, Content: moved.Content, HardLinkId: moved.HardLinkId, RemoteEntry: moved.RemoteEntry})
}

// moveRest moves into target what a rename of source, stopped by a filer
// restart, left behind. The filer moves a directory by storing it under its
// new name, moving its entries and deleting the old name, and a file by
// storing it under its new name and deleting the old one. moveRest does the
// same through the filer API, as the filer renames nothing from outside a
// bucket into one: a directory found in both places is merged, and a file
// found in both places only loses its old name.
func moveRest(ctx context.Context, client filer_pb.SeaweedFilerClient, source, target util.FullPath) error {
	var left []string
	for lastName, more := "", true; more; {
		var children []*filer_pb.Entry
		if err := filer_pb.SeaweedList(ctx, client, string(source), "", func(entry *filer_pb.Entry, isLast bool) error {
			children = append(children, entry)
			return nil
		}, lastName, false, 1024); err != nil {
			return fmt.Errorf("list %s: %w", source, err)
		}
		more = len(children) == 1024
		for _, child := range children {
			lastName = child.Name
			from, to := source.Child(child.Name), target.Child(child.Name)
			moved, err := lookupEntryIfExists(ctx, client, to)
			if err != nil {
				return fmt.Errorf("lookup %s: %w", to, err)
			}
			switch {
			case moved != nil && !sameMovedEntry(child, moved, source.Child(child.Name), target.Child(child.Name)),
				// deleting the old name would delete the remote object the new
				// one reads, or count off the hard link the new one holds
				child.RemoteEntry != nil,
				moved != nil && len(child.HardLinkId) > 0:
				left = append(left, string(from))
				continue
			case moved == nil:
				// storing a file with no ttl where the rules set one would
				// give it that ttl, and an old file would expire at once
				if child.Attributes != nil {
					child.Attributes.Inode = filer.FromPbEntry(string(source), child).ShownInode()
				}
				err = filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{Directory: string(target), Entry: child, OExcl: true,
					RequireNoTtl: !child.IsDirectory && child.Attributes.GetTtlSec() == 0})
				if errors.Is(err, filer_pb.ErrTtlNotAllowed) {
					left = append(left, string(from))
					continue
				}
			}
			if err == nil && child.IsDirectory {
				err = moveRest(ctx, client, from, to)
			} else if err == nil {
				err = filer_pb.DoRemove(ctx, client, string(source), child.Name, false, false, false, false, nil)
			}
			if err != nil {
				return fmt.Errorf("move %s => %s: %w", from, to, err)
			}
		}
	}
	if len(left) > 0 {
		return fmt.Errorf("left %s: each is a remote entry, a hard link already under %s, differs from the entry of its name there, or has no ttl where the path rules set one", strings.Join(left, " "), target)
	}
	dir, name := source.DirAndName()
	if err := filer_pb.DoRemove(ctx, client, dir, name, false, false, false, false, nil); err != nil {
		return fmt.Errorf("delete %s: %w", source, err)
	}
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

// wormRulesMoved returns the paths under newPrefix, one for each rule under
// either prefix, where files moved there from oldPrefix would be kept for less
// time, and those where they keep a WORM rule.
func wormRulesMoved(fc *filer.FilerConf, oldPrefix, newPrefix string) (shortened, retained []string) {
	seen := make(map[string]bool)
	for _, rule := range fc.ToProto().Locations {
		var suffix string
		switch {
		case strings.HasPrefix(rule.LocationPrefix, newPrefix):
			suffix = strings.TrimPrefix(rule.LocationPrefix, newPrefix)
		case strings.HasPrefix(rule.LocationPrefix, oldPrefix):
			suffix = strings.TrimPrefix(rule.LocationPrefix, oldPrefix)
		default:
			continue
		}
		if seen[suffix] {
			continue
		}
		seen[suffix] = true
		from := fc.MatchStorageRule(oldPrefix + suffix)
		if wormShortened(from, fc.MatchStorageRule(newPrefix+suffix)) {
			shortened = append(shortened, newPrefix+suffix)
		}
		if from.GetWorm() {
			retained = append(retained, newPrefix+suffix)
		}
	}
	return shortened, retained
}

func wormShortenedError(shortened []string) error {
	return fmt.Errorf("path rules would shorten the WORM retention of the files moved to %s", strings.Join(shortened, " "))
}

// wormShortened reports whether files kept under from would be kept for less
// time under to. A retention of zero keeps them for good.
func wormShortened(from, to *filer_pb.FilerConf_PathConf) bool {
	if !from.GetWorm() {
		return false
	}
	before, after := from.GetWormRetentionTimeSeconds(), to.GetWormRetentionTimeSeconds()
	return !to.GetWorm() || after != 0 && (before == 0 || after < before)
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
func updateFilerConf(commandEnv *CommandEnv, update func(fc *filer.FilerConf) error) error {
	return commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return filer.UpdateFilerConf(context.Background(), client, commandEnv.MasterClient, func(fc *filer.FilerConf) (changed bool, err error) {
			return true, update(fc)
		})
	})
}
