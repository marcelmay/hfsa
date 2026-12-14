package de.m3y.hadoop.hdfs.hfsa.core;


import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import de.m3y.hadoop.hdfs.hfsa.util.FsUtil;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto;
import org.apache.hadoop.hdfs.server.namenode.INodeId;
import org.apache.hadoop.thirdparty.protobuf.ByteString;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static de.m3y.hadoop.hdfs.hfsa.core.FsImageData.ROOT_PATH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

/**
 * fsi_small.img test data content:
 * <p>
 * perms / blocks / user / group /     size / modified      / full path
 * <pre>
 * drwxr-xr-x   - mm   supergroup          0 2017-07-22 09:58 /datalake
 * drwxr-xr-x   - mm   supergroup          0 2017-07-22 09:57 /datalake/asset1
 * drwxr-xr-x   - mm   supergroup          0 2017-07-22 10:01 /datalake/asset2
 * -rw-r--r--   1 mm   supergroup       1024 2017-07-22 10:00 /datalake/asset2/test_1KiB.img
 * -rw-r--r--   1 mm   supergroup    2097152 2017-07-22 10:01 /datalake/asset2/test_2MiB.img
 * drwxr-xr-x   - mm   supergroup          0 2017-07-22 10:01 /datalake/asset3
 * drwxr-xr-x   - mm   supergroup          0 2017-07-22 10:01 /datalake/asset3/subasset1
 * -rw-r--r--   1 mm   supergroup    2097152 2017-07-22 10:01 /datalake/asset3/subasset1/test_2MiB.img
 * drwxr-xr-x   - mm   supergroup          0 2017-07-22 10:01 /datalake/asset3/subasset2
 * -rw-r--r--   1 mm   supergroup    2097152 2017-07-22 10:01 /datalake/asset3/subasset2/test_2MiB.img
 * -rw-r--r--   1 mm   supergroup    2097152 2017-07-22 10:01 /datalake/asset3/test_2MiB.img
 * drwxr-xr-x   - mm   supergroup          0 2017-06-17 23:03 /test1
 * drwxr-xr-x   - mm   supergroup          0 2017-06-17 23:03 /test2
 * drwxr-xr-x   - mm   supergroup          0 2017-06-17 23:25 /test3
 * drwxr-xr-x   - mm   supergroup          0 2017-06-17 23:11 /test3/foo
 * drwxr-xr-x   - mm   supergroup          0 2017-06-17 23:25 /test3/foo/bar
 * -rw-r--r--   1 mm   nobody       20971520 2017-06-17 23:13 /test3/foo/bar/test_20MiB.img
 * -rw-r--r--   1 mm   supergroup    2097152 2017-06-17 23:10 /test3/foo/bar/test_2MiB.img
 * -rw-r--r--   1 mm   supergroup   41943040 2017-06-17 23:25 /test3/foo/bar/test_40MiB.img
 *
 * -rw-r--r--   1 mm   supergroup    4145152 2017-06-17 23:10 /test3/foo/bar/test_4MiB.img
 * -rw-r--r--   1 mm   supergroup    5181440 2017-06-17 23:10 /test3/foo/bar/test_5MiB.img
 *
 * -rw-r--r--   1 mm   supergroup   83886080 2017-06-17 23:25 /test3/foo/bar/test_80MiB.img
 * -rw-r--r--   1 root root             1024 2017-06-17 23:09 /test3/foo/test_1KiB.img
 * -rw-r--r--   1 mm   supergroup   20971520 2017-06-17 23:11 /test3/foo/test_20MiB.img
 * -rw-r--r--   1 mm   supergroup    1048576 2017-06-17 23:07 /test3/test.img
 * -rw-r--r--   1 foo  nobody      167772160 2017-06-17 23:25 /test3/test_160MiB.img
 * -rw-r--r--   1 mm   supergroup       2048 2017-07-08 08:00 /test_2KiB.img
 * drwxr-xr-x   - mm   supergroup          0 2017-06-17 23:04 /user
 * drwxr-xr-x   - mm   supergroup          0 2017-06-17 23:04 /user/mm
 *
 * </pre>
 */
public class FsImageLoaderTest {
    private static final Logger LOG = LoggerFactory.getLogger(FsImageLoaderTest.class);
    private FsImageData fsImageData;

    @Before
    public void setUp() throws IOException {
        try (RandomAccessFile file = new RandomAccessFile("src/test/resources/fsi_small_h3_2.img", "r")) {
            fsImageData = new FsImageLoader.Builder().parallel().build().load(file);
        }
    }

    @Test
    public void testLoadHadoop27xFsImage() throws IOException {
        try (RandomAccessFile file = new RandomAccessFile("src/test/resources/fsi_small_h2x.img", "r")) {
            final FsImageData hadoopV2xImage = new FsImageLoader.Builder().parallel().build().load(file);
            loadAndVisit(hadoopV2xImage, new FsVisitor.Builder());
        }
    }

    static class CountingVisitor implements FsVisitor {
        final FsImageData fsImageData;
        final AtomicLong numFiles = new AtomicLong(0);
        final AtomicLong sumFileSize = new AtomicLong(0);
        final AtomicLong numDirs = new AtomicLong(0);
        final AtomicLong numSymLinks = new AtomicLong(0);
        final Map<String,String> users = new ConcurrentHashMap<>();
        final Map<String,String> groups = new ConcurrentHashMap<>();

        CountingVisitor(FsImageData fsImageData) {
            this.fsImageData = fsImageData;
        }

        @Override
        public void onFile(FsImageProto.INodeSection.INode inode, String path) {
            numFiles.getAndIncrement();
            final FsImageProto.INodeSection.INodeFile file = inode.getFile();
            sumFileSize.getAndAdd(FsUtil.getFileSize(file));
            PermissionStatus p = fsImageData.getPermissionStatus(file.getPermission());
            users.put(p.getGroupName(),"");
            groups.put(p.getUserName(),"");
        }

        @Override
        public void onDirectory(FsImageProto.INodeSection.INode inode, String path) {
            numDirs.getAndIncrement();
            PermissionStatus p = fsImageData.getPermissionStatus(inode.getDirectory().getPermission());
            users.put(p.getGroupName(),"");
            groups.put(p.getUserName(),"");
        }

        @Override
        public void onSymLink(FsImageProto.INodeSection.INode inode, String path) {
            numSymLinks.getAndIncrement();
            PermissionStatus p = fsImageData.getPermissionStatus(inode.getSymlink().getPermission());
            users.put(p.getGroupName(),"");
            groups.put(p.getUserName(),"");
        }
    }

    static class ExtendedCountingVisitor extends CountingVisitor {
        final Map<String,String> paths = new ConcurrentHashMap<>();
        final Map<String,String> files = new ConcurrentHashMap<>();

        ExtendedCountingVisitor(FsImageData fsImageData) {
            super(fsImageData);
        }

        @Override
        public void onFile(FsImageProto.INodeSection.INode inode, String path) {
            super.onFile(inode, path);

            final String fileName = (FsImageData.ROOT_PATH.equals(path) ? path : path + '/') +
                    inode.getName().toStringUtf8();
            LOG.debug(fileName);
            files.put(fileName,"");
            paths.put(path,"");
        }

        @Override
        public void onDirectory(FsImageProto.INodeSection.INode inode, String path) {
            super.onDirectory(inode, path);
            final String dirName = (FsImageData.ROOT_PATH.equals(path) ? path : path + '/') +
                    inode.getName().toStringUtf8();
            paths.put(dirName,"");
            LOG.debug(dirName);
        }

        @Override
        public void onSymLink(FsImageProto.INodeSection.INode inode, String path) {
            super.onDirectory(inode, path);
            paths.put(path,"");
        }
    }

    @Test
    public void testLoadHadoop33xCompressedFsImage() throws IOException {
        try (RandomAccessFile file = new RandomAccessFile("src/test/resources/fsimage_d800_f210k_compressed.img", "r")) {
            final FsImageData hadoopV3xCompressedImage = new FsImageLoader.Builder().parallel().build().load(file);
            final CountingVisitor visitor = new CountingVisitor(hadoopV3xCompressedImage);
            new FsVisitor.Builder().parallel().visit(hadoopV3xCompressedImage, visitor);
            assertThat(visitor.groups).hasSize(1);
            assertThat(visitor.users).hasSize(1);
            assertThat(visitor.numFiles.get()).isEqualTo(209560L);
            assertThat(visitor.numDirs.get()).isEqualTo(807L);
            assertThat(visitor.numSymLinks.get()).isZero();
        }
    }

    @Test
    public void testLoadAndVisitParallel() throws IOException {
        loadAndVisit(fsImageData, new FsVisitor.Builder().parallel());
    }

    @Test
    public void testLoadAndVisit() throws IOException {
        loadAndVisit(fsImageData, new FsVisitor.Builder());
    }

    private void loadAndVisit(FsImageData fsImageData, FsVisitor.Builder builder) throws IOException {
        final ExtendedCountingVisitor visitor = new ExtendedCountingVisitor(fsImageData);
        builder.visit(fsImageData, visitor);

        assertThat(visitor.users).hasSize(3);
        assertThat(visitor.groups).hasSize(3);
        assertThat(visitor.numDirs.get()).isEqualTo(14);
        assertThat(visitor.numFiles.get()).isEqualTo(16);
        assertThat(visitor.numSymLinks.get()).isZero();
        assertThat(visitor.sumFileSize.get()).isEqualTo(356417536L);

        String[] expectedPaths = new String[]{
                "/", "/test1", "/test2", "/test3", "/test3/foo", "/test3/foo/bar", "/user", "/user/mm",
                "/datalake", "/datalake/asset1", "/datalake/asset2",
                "/datalake/asset3", "/datalake/asset3/subasset1", "/datalake/asset3/subasset2"};
        assertThat(visitor.paths.keySet()).containsExactlyInAnyOrder(expectedPaths);

        String[] expectedFiles = new String[]{
                "/test_2KiB.img",
                "/test3/test.img",
                "/test3/test_160MiB.img",
                "/test3/foo/test_1KiB.img",
                "/test3/foo/test_20MiB.img",
                "/test3/foo/bar/test_20MiB.img",
                "/test3/foo/bar/test_2MiB.img",
                "/test3/foo/bar/test_40MiB.img",
                "/test3/foo/bar/test_4MiB.img",
                "/test3/foo/bar/test_5MiB.img",
                "/test3/foo/bar/test_80MiB.img",
                "/datalake/asset2/test_1KiB.img",
                "/datalake/asset2/test_2MiB.img",
                "/datalake/asset3/subasset1/test_2MiB.img",
                "/datalake/asset3/subasset2/test_2MiB.img",
                "/datalake/asset3/test_2MiB.img"
        };
        assertThat(visitor.files.keySet()).containsExactlyInAnyOrder(expectedFiles);

        assertThat(fsImageData.getINodeFromPath("/test3/foo/bar/test_40MiB.img").getFile().getReplication())
                .isEqualTo(1);
        assertThat(FsUtil.getFileReplication(fsImageData.getINodeFromPath("/test3/foo/bar/test_40MiB.img").getFile()))
                .isEqualTo(1);
        assertThat(fsImageData.getINodeFromPath("/test3/foo/bar/test_80MiB.img").getFile().getReplication())
                .isEqualTo(3);
        assertThat(FsUtil.getFileReplication(fsImageData.getINodeFromPath("/test3/foo/bar/test_80MiB.img").getFile()))
                .isEqualTo(3);
        assertThat(fsImageData.getINodeFromPath("/test3/foo/bar/test_4MiB.img").getFile().getReplication())
                .isEqualTo(5);
        assertThat(FsUtil.getFileReplication(fsImageData.getINodeFromPath("/test3/foo/bar/test_4MiB.img").getFile()))
                .isEqualTo(5);

        assertThat(fsImageData.getNumChildren(fsImageData.getINodeFromPath("/datalake"))).isEqualTo(3);
        assertThat(fsImageData.getNumChildren(fsImageData.getINodeFromPath("/test3"))).isEqualTo(3);
        assertThat(fsImageData.getNumChildren(fsImageData.getINodeFromPath("/test3/foo"))).isEqualTo(3);
        assertThat(fsImageData.getNumChildren(fsImageData.getINodeFromPath("/test3/foo/bar/"))).isEqualTo(6);
    }

    @Test
    public void testLoadAndVisitWithPath() throws IOException {
        final ExtendedCountingVisitor visitor = new ExtendedCountingVisitor(fsImageData);

        new FsVisitor.Builder().visit(fsImageData, visitor , "/test3");

        assertThat(visitor.users).hasSize(3);
        assertThat(visitor.groups).hasSize(3);
        assertThat(visitor.numDirs.get()).isEqualTo(3);
        assertThat(visitor.numFiles.get()).isEqualTo(10);
        assertThat(visitor.numSymLinks.get()).isZero();
        assertThat(visitor.sumFileSize.get()).isEqualTo(348025856L);

        String[] expectedPaths = new String[]{
                "/test3", "/test3/foo", "/test3/foo/bar"};
        assertThat(visitor.paths.keySet()).containsExactlyInAnyOrder(expectedPaths);

        String[] expectedFiles = new String[]{
                "/test3/test.img",
                "/test3/test_160MiB.img",
                "/test3/foo/test_1KiB.img",
                "/test3/foo/test_20MiB.img",
                "/test3/foo/bar/test_20MiB.img",
                "/test3/foo/bar/test_2MiB.img",
                "/test3/foo/bar/test_40MiB.img",
                "/test3/foo/bar/test_4MiB.img",
                "/test3/foo/bar/test_5MiB.img",
                "/test3/foo/bar/test_80MiB.img"
        };
        assertThat(visitor.files.keySet()).containsExactlyInAnyOrder(expectedFiles);
    }

    @Test
    public void testGetInodeFromPath() throws IOException {
        final FsImageProto.INodeSection.INode rootNode = fsImageData.getINodeFromPath("/");
        // Root node has empty name
        assertThat(rootNode.getName().toStringUtf8()).isEmpty();
        assertThat(rootNode.getType()).isEqualTo(FsImageProto.INodeSection.INode.Type.DIRECTORY);

        final FsImageProto.INodeSection.INode test3Node = fsImageData.getINodeFromPath("/test3");
        assertThat(test3Node.getName().toStringUtf8()).isEqualTo("test3");
        assertThat(test3Node.getType()).isEqualTo(FsImageProto.INodeSection.INode.Type.DIRECTORY);

        final FsImageProto.INodeSection.INode test3FooBarNode = fsImageData.getINodeFromPath("/test3/foo/bar");
        assertThat(test3FooBarNode.getName().toStringUtf8()).isEqualTo("bar");
        assertThat(test3FooBarNode.getType()).isEqualTo(FsImageProto.INodeSection.INode.Type.DIRECTORY);

        final FsImageProto.INodeSection.INode fileNode = fsImageData.getINodeFromPath("/test3/test_160MiB.img");
        assertThat(fileNode.getName().toStringUtf8()).isEqualTo("test_160MiB.img");
        assertThat(fileNode.getType()).isEqualTo(FsImageProto.INodeSection.INode.Type.FILE);

        // Behave like java.io.File (POSIX), which allows redundant slashes
        final FsImageProto.INodeSection.INode rootRootNode = fsImageData.getINodeFromPath("//");
        assertThat(rootRootNode.getName().toStringUtf8()).isEmpty();

        final FsImageProto.INodeSection.INode r3Node = fsImageData.getINodeFromPath("///");
        assertThat(r3Node.getName().toStringUtf8()).isEmpty();

        final FsImageProto.INodeSection.INode r3FileNode = fsImageData.getINodeFromPath("///test3//test_160MiB.img");
        assertThat(r3FileNode.getName().toStringUtf8()).isEqualTo("test_160MiB.img");
    }

    @Test
    public void testGetChildDirectories() throws IOException {
        List<String> childPaths = fsImageData.getChildDirectories("/");
        String[] expectedChildPaths = new String[]{"/user", "/test1", "/test2", "/test3", "/datalake"};
        assertThat(childPaths).containsExactlyInAnyOrder(expectedChildPaths);

        childPaths = fsImageData.getChildDirectories("/datalake");
        expectedChildPaths = new String[]{"/datalake/asset1", "/datalake/asset2", "/datalake/asset3"};
        assertThat(childPaths).containsExactlyInAnyOrder(expectedChildPaths);

        childPaths = fsImageData.getChildDirectories("/datalake/");
        expectedChildPaths = new String[]{"/datalake/asset1", "/datalake/asset2", "/datalake/asset3"};
        assertThat(childPaths).containsExactlyInAnyOrder(expectedChildPaths);

        // Using name filter
        childPaths = fsImageData.getChildDirectories("/datalake/", inode -> inode.getName().toStringUtf8().contains("2") );
        expectedChildPaths = new String[]{"/datalake/asset2"};
        assertThat(childPaths).containsExactlyInAnyOrder(expectedChildPaths);

        childPaths = fsImageData.getChildDirectories("/", inode -> inode.getName().toStringUtf8().startsWith("test") );
        expectedChildPaths = new String[]{"/test1", "/test2", "/test3"};
        assertThat(childPaths).containsExactlyInAnyOrder(expectedChildPaths);
    }

    @Test
    public void testGetFileINodesInDirectory() throws IOException {
        // Directory with no files but another directory
        List<FsImageProto.INodeSection.INode> files = fsImageData.getFileINodesInDirectory("/user");
        assertThat(files).isEmpty();

        // Directory with two files
        files = fsImageData.getFileINodesInDirectory("/test3");
        assertThat(files).hasSize(2);
        final List<String> fileNames = files.stream().map((n) -> n.getName().toStringUtf8()).collect(Collectors.toList());
        assertThat(fileNames)
                .contains("test.img")
                .contains("test_160MiB.img");

        // Root has a single file
        files = fsImageData.getFileINodesInDirectory("/");
        assertThat(files).hasSize(1);

        // Invalid directory
        assertThatExceptionOfType(FileNotFoundException.class)
                .isThrownBy(() -> fsImageData.getFileINodesInDirectory("/does-not-exist"));

        // Invalid directory : path is a file
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> fsImageData.getFileINodesInDirectory("/test3/test.img"));
    }

    @Test
    public void testHasINode() throws IOException {
        assertThat(fsImageData.hasINode("/user")).isTrue();
        assertThat(fsImageData.hasINode("/test3/test.img")).isTrue();
        assertThat(fsImageData.hasINode("/does-not-exist")).isFalse();
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> fsImageData.hasINode("invalid-path"));

        assertThat(fsImageData.hasINode("/")).isTrue();
        assertThat(fsImageData.hasINode("//")).isTrue();
    }

    @Test
    public void testHasChildren() throws IOException {
        assertThat(fsImageData.hasChildren("/")).isTrue();
        assertThat(fsImageData.hasChildren(fsImageData.getINodeFromPath("/").getId())).isTrue();
        assertThat(fsImageData.hasChildren("/user")).isTrue();
        assertThat(fsImageData.hasChildren(fsImageData.getINodeFromPath("/user").getId())).isTrue();
        assertThat(fsImageData.hasChildren("/test3/foo/bar/")).isTrue();
        assertThat(fsImageData.hasChildren(fsImageData.getINodeFromPath("/test3/foo/bar/").getId())).isTrue();
        assertThat(fsImageData.hasChildren("/test3/foo/bar")).isTrue();
        assertThat(fsImageData.hasChildren(fsImageData.getINodeFromPath("/test3/foo/bar").getId())).isTrue();
        assertThat(fsImageData.hasChildren("/test1")).isFalse();
        assertThat(fsImageData.hasChildren(fsImageData.getINodeFromPath("/test1").getId())).isFalse();
        assertThatExceptionOfType(FileNotFoundException.class)
                .isThrownBy(() -> fsImageData.hasChildren("/test3/nonexistent/path"));
    }

    @Test
    public void testGetBlockStoragePolicy() throws IOException {
        FsImageProto.INodeSection.INodeFile file = FsImageProto.INodeSection.INodeFile.newBuilder()
                .setStoragePolicyID(HdfsConstants.ONESSD_STORAGE_POLICY_ID)
                .build();
        assertThat(FsUtil.getBlockStoragePolicy(file).getName()).isEqualTo(HdfsConstants.ONESSD_STORAGE_POLICY_NAME);

        FsImageProto.INodeSection.INode iNode = fsImageData.getINodeFromPath("/test_2KiB.img");
        assertThat(FsUtil.getBlockStoragePolicy(iNode.getFile()).getId()).isEqualTo(HdfsConstants.HOT_STORAGE_POLICY_ID);
    }

    @Test
    public void testLoadEmptyFSImage() throws IOException {
        try (RandomAccessFile file = new RandomAccessFile("src/test/resources/fsimage_0000000000000000000", "r")) {
            final FsImageData emptyImage = new FsImageLoader.Builder().build().load(file);
            AtomicBoolean rootVisited = new AtomicBoolean(false);
            new FsVisitor.Builder().visit(emptyImage, new FsVisitor() {
                @Override
                public void onFile(FsImageProto.INodeSection.INode inode, String path) {
                    // Nothing
                }

                @Override
                public void onDirectory(FsImageProto.INodeSection.INode inode, String path) {
                    // Nothing
                    rootVisited.set(ROOT_PATH.equals(path));
                }

                @Override
                public void onSymLink(FsImageProto.INodeSection.INode inode, String path) {
                    // Nothing
                }
            });
            assertThat(rootVisited).isTrue();
        }
    }

    @Test
    public void testNormalizePath() {
        assertThat(FsImageData.normalizePath("/")).isEqualTo("/");
        assertThat(FsImageData.normalizePath("//")).isEqualTo("/");
        assertThat(FsImageData.normalizePath("//test/foo")).isEqualTo("/test/foo");
        assertThat(FsImageData.normalizePath("/test/foo")).isEqualTo("/test/foo");
        assertThat(FsImageData.normalizePath("/test//foo")).isEqualTo("/test/foo");
        assertThat(FsImageData.normalizePath("/test//foo///bar///")).isEqualTo("/test/foo/bar");
    }

    @Test
    public void testContiguousRepositoryEmpty() throws IOException {
        FsImageProto.INodeSection section = FsImageProto.INodeSection.newBuilder()
                .setNumInodes(0)
                .build();
        FsImageLoader.INodesRepository repo = new FsImageLoader.ContiguousINodesRepository.Builder()
                .build(section, new ByteArrayInputStream(new byte[0]), 0);
        assertThat(repo.getSize()).isZero();
        assertThatExceptionOfType(IllegalArgumentException.class)
                .isThrownBy(() -> repo.getInode(INodeId.ROOT_INODE_ID));
    }

    @Test
    public void testContiguousRepositoryUnsortedParallelMatchesSequential() throws IOException {
        var sequentialBuilder = new FsImageLoader.ContiguousINodesRepository.Builder();
        var parallelBuilder = new FsImageLoader.ContiguousINodesRepository.ParallelBuilder();

        int[] sizes = {1, 16,
                FsImageLoader.ContiguousINodesRepository.ParallelBuilder.PARALLEL_SORT_THRESHOLD - 1,
                FsImageLoader.ContiguousINodesRepository.ParallelBuilder.PARALLEL_SORT_THRESHOLD,
                FsImageLoader.ContiguousINodesRepository.ParallelBuilder.PARALLEL_SORT_THRESHOLD + 123};
        for (int size : sizes) {
            long[] ids = new long[size];
            ids[0] = INodeId.ROOT_INODE_ID;
            for (int i = 1; i < size; i++) {
                ids[i] = INodeId.ROOT_INODE_ID + i;
            }
            // Shuffle IDs deterministically to exercise unsorted sorting path
            Random random = new Random(42L + size);
            for (int i = size - 1; i > 0; i--) {
                int j = random.nextInt(i + 1);
                long tmp = ids[i];
                ids[i] = ids[j];
                ids[j] = tmp;
            }

            ByteArrayOutputStream baos = new ByteArrayOutputStream(size * 24);
            for (long id : ids) {
                FsImageProto.INodeSection.INode.newBuilder()
                        .setType(id == INodeId.ROOT_INODE_ID
                                ? FsImageProto.INodeSection.INode.Type.DIRECTORY
                                : FsImageProto.INodeSection.INode.Type.FILE)
                        .setId(id)
                        .setName(ByteString.copyFromUtf8("n" + id))
                        .build()
                        .writeDelimitedTo(baos);
            }
            byte[] data = baos.toByteArray();
            FsImageProto.INodeSection section = FsImageProto.INodeSection.newBuilder()
                    .setNumInodes(size)
                    .build();

            FsImageLoader.INodesRepository seqRepo = sequentialBuilder.build(
                    section, new ByteArrayInputStream(data), data.length);
            FsImageLoader.INodesRepository parRepo = parallelBuilder.build(
                    section, new ByteArrayInputStream(data), data.length);

            assertThat(seqRepo.getSize()).isEqualTo(size);
            assertThat(parRepo.getSize()).isEqualTo(size);

            // Spot-check root, boundaries, and strided samples
            long[] checkIds = {INodeId.ROOT_INODE_ID, INodeId.ROOT_INODE_ID + size / 2, INodeId.ROOT_INODE_ID + size - 1};
            for (long id : checkIds) {
                assertThat(seqRepo.getInode(id).getName().toStringUtf8()).isEqualTo("n" + id);
                assertThat(parRepo.getInode(id).getName().toStringUtf8()).isEqualTo("n" + id);
            }
            assertThatExceptionOfType(IllegalArgumentException.class)
                    .isThrownBy(() -> seqRepo.getInode(INodeId.ROOT_INODE_ID + size + 999));
            assertThatExceptionOfType(IllegalArgumentException.class)
                    .isThrownBy(() -> parRepo.getInode(INodeId.ROOT_INODE_ID + size + 999));
        }
    }

    @Test
    public void testContiguousRepositoryMultiSlabAndOversizedInode() throws IOException {
        // Use tiny 128-byte slabs to force multiple slabs and an INode larger than maxSlabSize
        var builder = new FsImageLoader.ContiguousINodesRepository.Builder(128);
        String longName = "x".repeat(300);

        List<FsImageProto.INodeSection.INode> expected = List.of(
                FsImageProto.INodeSection.INode.newBuilder()
                        .setType(FsImageProto.INodeSection.INode.Type.FILE)
                        .setId(INodeId.ROOT_INODE_ID + 3)
                        .setName(ByteString.copyFromUtf8("normal_3"))
                        .build(),
                FsImageProto.INodeSection.INode.newBuilder()
                        .setType(FsImageProto.INodeSection.INode.Type.FILE)
                        .setId(INodeId.ROOT_INODE_ID + 2)
                        .setName(ByteString.copyFromUtf8(longName))
                        .build(),
                FsImageProto.INodeSection.INode.newBuilder()
                        .setType(FsImageProto.INodeSection.INode.Type.DIRECTORY)
                        .setId(INodeId.ROOT_INODE_ID)
                        .setName(ByteString.EMPTY)
                        .build(),
                FsImageProto.INodeSection.INode.newBuilder()
                        .setType(FsImageProto.INodeSection.INode.Type.FILE)
                        .setId(INodeId.ROOT_INODE_ID + 1)
                        .setName(ByteString.copyFromUtf8("a".repeat(90)))
                        .build(),
                FsImageProto.INodeSection.INode.newBuilder()
                        .setType(FsImageProto.INodeSection.INode.Type.FILE)
                        .setId(INodeId.ROOT_INODE_ID + 4)
                        .setName(ByteString.copyFromUtf8("b".repeat(90)))
                        .build()
        );

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        for (FsImageProto.INodeSection.INode inode : expected) {
            inode.writeDelimitedTo(baos);
        }
        byte[] data = baos.toByteArray();
        FsImageProto.INodeSection section = FsImageProto.INodeSection.newBuilder()
                .setNumInodes(expected.size())
                .build();

        FsImageLoader.ContiguousINodesRepository repo =
                (FsImageLoader.ContiguousINodesRepository) builder.build(section, new ByteArrayInputStream(data), data.length);
        assertThat(repo.getSize()).isEqualTo(expected.size());
        assertThat(repo.getSlabCount()).isGreaterThan(2);

        for (FsImageProto.INodeSection.INode inode : expected) {
            assertThat(repo.getInode(inode.getId())).isEqualTo(inode);
        }
    }

    @Test
    public void testContiguousRepositoryOversizedLengthSentinel() throws IOException {
        FsImageProto.INodeSection.INode root = FsImageProto.INodeSection.INode.newBuilder()
                .setType(FsImageProto.INodeSection.INode.Type.DIRECTORY)
                .setId(INodeId.ROOT_INODE_ID)
                .setName(ByteString.EMPTY)
                .build();
        FsImageProto.INodeSection.INode file = FsImageProto.INodeSection.INode.newBuilder()
                .setType(FsImageProto.INodeSection.INode.Type.FILE)
                .setId(INodeId.ROOT_INODE_ID + 1)
                .setName(ByteString.copyFromUtf8("sentinel_file"))
                .build();

        byte[] rootBytes = root.toByteArray();
        byte[] fileBytes = file.toByteArray();
        long[] ids = {INodeId.ROOT_INODE_ID, INodeId.ROOT_INODE_ID + 1};
        long[] packed = {
                FsImageLoader.ContiguousINodesRepository.packPosition(0, 0, rootBytes.length),
                FsImageLoader.ContiguousINodesRepository.packPosition(
                        1, 0, FsImageLoader.ContiguousINodesRepository.OVERSIZED_LENGTH_SENTINEL)
        };
        var repo = new FsImageLoader.ContiguousINodesRepository(new byte[][]{rootBytes, fileBytes}, ids, packed);
        assertThat(repo.getInode(INodeId.ROOT_INODE_ID)).isEqualTo(root);
        assertThat(repo.getInode(INodeId.ROOT_INODE_ID + 1)).isEqualTo(file);
    }
}
