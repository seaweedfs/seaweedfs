package seaweed.hdfs;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.ParentNotDirectoryException;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PathIsNotEmptyDirectoryException;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.FsCreateModes;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import seaweedfs.client.*;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiConsumer;

import static seaweed.hdfs.SeaweedFileSystem.*;

public class SeaweedFileSystemStore {

    private static final Logger LOG = LoggerFactory.getLogger(SeaweedFileSystemStore.class);

    private FilerClient filerClient;
    private Configuration conf;

    public SeaweedFileSystemStore(String host, int port, int grpcPort, String cn, Configuration conf) throws IOException {
        filerClient = new FilerClient(host, port, grpcPort, cn);
        this.conf = conf;
        try {
            SeaweedFileSystem.applyFilerCredentials(conf, filerClient.getFilerCredentials());
        } catch (IOException | RuntimeException e) {
            close();
            throw e;
        }
        String volumeServerAccessMode = this.conf.get(FS_SEAWEED_VOLUME_SERVER_ACCESS, "direct");
        if (volumeServerAccessMode.equals("publicUrl")) {
            filerClient.setAccessVolumeServerByPublicUrl();
        } else if (volumeServerAccessMode.equals("filerProxy")) {
            filerClient.setAccessVolumeServerByFilerProxy();
        }
    }

    public void close() {
        try {
            this.filerClient.shutdown();
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
    }

    public static String getParentDirectory(Path path) {
        return path.isRoot() ? "/" : path.getParent().toUri().getPath();
    }

    static int permissionToMode(FsPermission permission, boolean isDirectory) {
        int p = permission.toShort();
        if (isDirectory) {
            p = p | 1 << 31;
        }
        return p;
    }

    public boolean createDirectory(final Path path, UserGroupInformation currentUser,
            final FsPermission permission, final FsPermission umask) throws IOException {

        LOG.debug("createDirectory path: {} permission: {} umask: {}",
                path,
                permission,
                umask);

        if (isBelowFile(path)) {
            throw new ParentNotDirectoryException(path + " is below a file");
        }

        return filerClient.mkdirs(
                path.toUri().getPath(),
                permissionToMode(FsCreateModes.applyUMask(permission, umask), true),
                currentUser.getUserName(),
                currentUser.getGroupNames());
    }

    public FileStatus[] listEntries(final Path path) throws IOException {
        LOG.debug("listEntries path: {}", path);

        FileStatus pathStatus = getFileStatus(path);

        if (pathStatus == null) {
            return new FileStatus[0];
        }

        if (!pathStatus.isDirectory()) {
            return new FileStatus[] { pathStatus };
        }

        List<FileStatus> fileStatuses = new ArrayList<FileStatus>();

        List<FilerProto.Entry> entries;
        try {
            entries = filerClient.listEntries(path.toUri().getPath());
        } catch (RuntimeException e) {
            throw new IOException("Failed to list " + path + ": " + e.getMessage(), e);
        }

        for (FilerProto.Entry entry : entries) {

            FileStatus fileStatus = doGetFileStatus(new Path(path, entry.getName()), entry);

            fileStatuses.add(fileStatus);
        }
        LOG.debug("listEntries path: {} size {}", fileStatuses, fileStatuses.size());
        return fileStatuses.toArray(new FileStatus[0]);

    }

    public FileStatus getFileStatus(final Path path) throws IOException {

        FilerProto.Entry entry = lookupEntry(path);
        if (entry == null) {
            throw new FileNotFoundException("File does not exist: " + path);
        }
        LOG.debug("doGetFileStatus path:{} entry:{}", path, entry);

        FileStatus fileStatus = doGetFileStatus(path, entry);
        return fileStatus;
    }

    /** Deletes an existing path other than the root, or throws. */
    public void deleteEntry(final Path path, boolean recursive) throws IOException {
        LOG.debug("deleteEntry path: {} recursive: {}", path, recursive);

        String error;
        try {
            error = filerClient.getBlockingStub().deleteEntry(FilerProto.DeleteEntryRequest.newBuilder()
                    .setDirectory(getParentDirectory(path))
                    .setName(path.getName())
                    .setIsDeleteData(true)
                    .setIsRecursive(recursive)
                    .build()).getError();
        } catch (RuntimeException e) {
            throw new IOException("Failed to delete " + path + ": " + e.getMessage(), e);
        }
        if (error.startsWith("fail to delete non-empty folder")) {
            throw new PathIsNotEmptyDirectoryException(path.toString());
        }
        if (!error.isEmpty()) {
            throw new IOException("Failed to delete " + path + ": " + error);
        }
    }

    private FileStatus doGetFileStatus(Path path, FilerProto.Entry entry) {
        FilerProto.FuseAttributes attributes = entry.getAttributes();
        long length = SeaweedRead.fileSize(entry);
        boolean isDir = entry.getIsDirectory();
        int block_replication = 1;
        int blocksize = this.conf.getInt(FS_SEAWEED_BUFFER_SIZE, FS_SEAWEED_DEFAULT_BUFFER_SIZE);
        long modification_time = attributes.getMtime() * 1000 + attributes.getMtimeNs() / 1000000; // milliseconds
        long access_time = attributes.getAtime() * 1000 + attributes.getAtimeNs() / 1000000;
        FsPermission permission = FsPermission.createImmutable((short) attributes.getFileMode());
        String owner = attributes.getUserName();
        String group = attributes.getGroupNameCount() > 0 ? attributes.getGroupName(0) : "";
        return new FileStatus(length, isDir, block_replication, blocksize,
                modification_time, access_time, permission, owner, group, null, path);
    }

    /** Returns null for a missing path; a filer that cannot tell is an IOException. */
    public FilerProto.Entry lookupEntry(Path path) throws IOException {

        try {
            return filerClient.lookupEntry(getParentDirectory(path), path.getName());
        } catch (RuntimeException e) {
            throw new IOException("Failed to look up " + path + ": " + e.getMessage(), e);
        }

    }

    /** Returns whether the filer renamed source. An existing destination is not replaced. */
    public boolean rename(Path source, Path destination) throws IOException {

        LOG.debug("rename source: {} destination:{}", source, destination);

        if (source.isRoot()) {
            return false;
        }

        FilerProto.Entry entry = lookupEntry(source);
        if (entry == null) {
            LOG.warn("rename non-existing source: {}", source);
            return false;
        }

        return filerClient.atomicRenameEntry(getParentDirectory(source), source.getName(),
                getParentDirectory(destination), destination.getName(), true);
    }

    /**
     * Returns whether the closest existing path above the given one is a file. The
     * filer would turn that file into a directory.
     */
    boolean isBelowFile(Path path) throws IOException {
        for (Path parent = path.getParent(); parent != null && !parent.isRoot(); parent = parent.getParent()) {
            FilerProto.Entry entry = lookupEntry(parent);
            if (entry != null) {
                return !entry.getIsDirectory();
            }
        }
        return false;
    }

    public OutputStream createFile(final Path path,
            final boolean overwrite,
            FsPermission permission,
            int bufferSize,
            String replication) throws IOException {

        permission = permission == null ? FsPermission.getFileDefault() : permission;

        
        LOG.debug("createFile path: {} overwrite: {} permission: {}",
                path,
                overwrite,
                permission.toString());

        if (path.isRoot()) {
            throw new FileAlreadyExistsException("/ is a directory");
        }

        UserGroupInformation userGroupInformation = UserGroupInformation.getCurrentUser();
        long now = System.currentTimeMillis() / 1000L;

        FilerProto.Entry.Builder entry = FilerProto.Entry.newBuilder()
                .setName(path.getName())
                .setIsDirectory(false)
                .setAttributes(FilerProto.FuseAttributes.newBuilder()
                        .setFileMode(permissionToMode(permission, false))
                        .setCrtime(now)
                        .setMtime(now)
                        .setUserName(userGroupInformation.getUserName())
                        .clearGroupName()
                        .addAllGroupName(Arrays.asList(userGroupInformation.getGroupNames())));

        // the filer decides whether the file exists, so only one of several clients creates it
        FilerProto.CreateEntryResponse response = filerClient.getBlockingStub().createEntry(
                FilerProto.CreateEntryRequest.newBuilder()
                        .setDirectory(getParentDirectory(path))
                        .setEntry(entry)
                        .setOExcl(!overwrite)
                        .build());
        // filers before the error codes send only the text
        if (response.getErrorCode() == FilerProto.FilerError.ENTRY_ALREADY_EXISTS
                || response.getError().startsWith("EEXIST: ")) {
            throw new FileAlreadyExistsException(path + " already exists");
        }
        if (response.getErrorCode() == FilerProto.FilerError.EXISTING_IS_DIRECTORY) {
            throw new FileAlreadyExistsException(path + " is a directory");
        }
        if (!response.getError().isEmpty()) {
            throw new IOException(response.getError());
        }

        return new SeaweedHadoopOutputStream(filerClient, path.toString(), entry, 0, bufferSize, replication);

    }

    public OutputStream appendFile(final Path path, int bufferSize) throws IOException {

        LOG.debug("appendFile path: {}", path);

        FilerProto.Entry existingEntry = lookupEntry(path);
        if (existingEntry == null) {
            throw new FileNotFoundException("append to non-exist file " + path);
        }
        if (existingEntry.getIsDirectory()) {
            throw new FileNotFoundException(path + " is a directory");
        }

        FilerProto.Entry.Builder entry = existingEntry.toBuilder().clearContent();
        entry.getAttributesBuilder().setMtime(System.currentTimeMillis() / 1000L).setMtimeNs(0);

        // content the filer keeps in the entry moves into the first chunk, as far as the file goes
        long size = SeaweedRead.fileSize(existingEntry);
        byte[] content = existingEntry.getContent().toByteArray();
        long inFile = Math.min(content.length, size);
        if (inFile > 0) {
            SeaweedWrite.writeData(entry, "", "", filerClient, 0, content, 0, inFile, path.toUri().getPath());
        }
        return new SeaweedHadoopOutputStream(filerClient, path.toString(), entry, size, bufferSize, "");

    }

    public FSInputStream openFileForRead(final Path path, FileSystem.Statistics statistics) throws IOException {

        LOG.debug("openFileForRead path:{}", path);

        FilerProto.Entry entry = lookupEntry(path);

        if (entry == null) {
            throw new FileNotFoundException("read non-exist file " + path);
        }
        if (entry.getIsDirectory()) {
            throw new FileNotFoundException(path + " is a directory");
        }

        return new SeaweedHadoopInputStream(filerClient,
                statistics,
                path.toUri().getPath(),
                entry);
    }

    public void setOwner(Path path, String owner, String group) throws IOException {

        LOG.debug("setOwner path:{} owner:{} group:{}", path, owner, group);

        changeAttributes(path, (attributes, isDirectory) -> {
            if (owner != null) {
                attributes.setUserName(owner);
            }
            if (group != null) {
                attributes.clearGroupName();
                attributes.addGroupName(group);
            }
        });

    }

    public void setPermission(Path path, FsPermission permission) throws IOException {

        LOG.debug("setPermission path:{} permission:{}", path, permission);

        changeAttributes(path, (attributes, isDirectory) ->
                attributes.setFileMode(permissionToMode(permission, isDirectory)));

    }

    /** Sets the times in milliseconds; a negative one stays as it is. */
    public void setTimes(Path path, long mtime, long atime) throws IOException {

        LOG.debug("setTimes path:{} mtime:{} atime:{}", path, mtime, atime);

        changeAttributes(path, (attributes, isDirectory) -> {
            if (mtime >= 0) {
                attributes.setMtime(mtime / 1000).setMtimeNs((int) (mtime % 1000) * 1000000);
            }
            if (atime >= 0) {
                attributes.setAtime(atime / 1000).setAtimeNs((int) (atime % 1000) * 1000000);
            }
        });

    }

    /**
     * Changes attributes of an existing path. The filer takes the entry back only if it is still the one read
     * here, so what another client writes at the same time is not lost.
     */
    private void changeAttributes(Path path, BiConsumer<FilerProto.FuseAttributes.Builder, Boolean> change)
            throws IOException {
        String directory = getParentDirectory(path);
        for (int attempt = 1;; attempt++) {
            try {
                FilerProto.Entry entry = filerClient.getBlockingStub().lookupDirectoryEntry(
                        FilerProto.LookupDirectoryEntryRequest.newBuilder()
                                .setDirectory(directory).setName(path.getName()).build()).getEntry();
                FilerProto.Entry.Builder changed = entry.toBuilder();
                change.accept(changed.getAttributesBuilder(), entry.getIsDirectory());
                filerClient.getBlockingStub().updateEntry(FilerProto.UpdateEntryRequest.newBuilder()
                        .setDirectory(directory)
                        .setEntry(changed)
                        .setCondition(FilerProto.WriteCondition.newBuilder()
                                .addClauses(FilerProto.WriteCondition.Clause.newBuilder()
                                        .setKind(FilerProto.WriteCondition.Kind.IF_ENTRY_EQUAL)
                                        .setExpectedEntry(entry)))
                        .build());
                return;
            } catch (StatusRuntimeException e) {
                if (lookupEntry(path) == null) {
                    throw new FileNotFoundException("File does not exist: " + path);
                }
                if (e.getStatus().getCode() != Status.Code.FAILED_PRECONDITION || attempt == 100) {
                    throw new IOException("Failed to update " + path + ": " + e.getMessage(), e);
                }
            }
        }
    }

}
