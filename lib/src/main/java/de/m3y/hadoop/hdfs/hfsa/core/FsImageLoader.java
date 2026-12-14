/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package de.m3y.hadoop.hdfs.hfsa.core;

import java.io.EOFException;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import com.google.common.primitives.ImmutableLongArray;
import it.unimi.dsi.fastutil.io.FastBufferedInputStream;
import it.unimi.dsi.fastutil.longs.Long2ObjectLinkedOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.server.namenode.FSImageFormatProtobuf.SectionName;
import org.apache.hadoop.hdfs.server.namenode.FSImageUtil;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.FileSummary;
import org.apache.hadoop.hdfs.server.namenode.FsImageProto.INodeSection.INode;
import org.apache.hadoop.hdfs.server.namenode.INodeId;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.thirdparty.protobuf.CodedInputStream;
import org.apache.hadoop.thirdparty.protobuf.InvalidProtocolBufferException;
import org.apache.hadoop.thirdparty.protobuf.Parser;
import org.apache.hadoop.util.LimitInputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.hadoop.hdfs.server.namenode.SerialNumberManager.StringTable;
import static org.apache.hadoop.hdfs.server.namenode.SerialNumberManager.newStringTable;

/**
 * FSImageLoader loads fsimage and provides methods to return
 * file status of the namespace of the fsimage.
 * <p>
 * Note: This class is based on the original FSImageLoader from Hadoop:
 * <a href="https://github.com/apache/hadoop/blob/master/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/tools/offlineImageViewer/FSImageLoader.java">https://github.com/apache/hadoop/blob/master/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/tools/offlineImageViewer/FSImageLoader.java</a>
 * <p>
 * An introduction to FSImage design:
 * <a href="https://jira.apache.org/jira/browse/HDFS-5698">https://jira.apache.org/jira/browse/HDFS-5698</a>
 * <p>
 * Usage:
 * <code>
 * new FSImageLoader.Builder()
 * .parallel()
 * .build()
 * .load(new RandomAccessFile("src/test/resources/fsi_small_h3_2.img", "r"));
 * </code>
 */
public class FsImageLoader {
    private static final Logger LOG = LoggerFactory.getLogger(FsImageLoader.class);
    private final Builder.LoadingStrategy loadingStrategy;

    public FsImageLoader(Builder.LoadingStrategy loadingStrategy) {
        this.loadingStrategy = loadingStrategy;
    }

    /**
     * Manages inodes.
     */
    interface INodesRepository {
        /**
         * Gets an inode by its identifier.
         *
         * @param inodeId the inode identifier.
         * @return the inode
         * @throws InvalidProtocolBufferException if protobuf deserialization fails
         */
        INode getInode(long inodeId) throws IOException;

        /**
         * Gets the number of inodes in this repository.
         *
         * @return the number of inodes.
         */
        int getSize();
    }

    interface INodesRepositoryBuilder {
        INodesRepository build(FsImageProto.INodeSection s, InputStream in, long length) throws IOException;
    }

    /**
     * Implementation of INode repository using chunked contiguous byte slabs and primitive index arrays.
     * <p>
     * Storing raw protobuf INode payloads in contiguous 16 MiB slabs eliminates per-INode {@code byte[]}
     * object headers and GC reference scanning while supporting FSImages larger than 2 GiB.
     */
    static class ContiguousINodesRepository implements INodesRepository {
        private static final Parser<INode> INODE_PARSER = INode.parser();
        static final int DEFAULT_MAX_SLAB_SIZE = 1 << 24; // 16 MiB
        static final int MIN_SLAB_SIZE = 4 * 1024; // 4 KiB
        static final int OFFSET_BITS = 24;
        static final int LENGTH_BITS = 24;
        static final int OFFSET_MASK = (1 << OFFSET_BITS) - 1;
        static final int LENGTH_MASK = (1 << LENGTH_BITS) - 1;
        static final int OVERSIZED_LENGTH_SENTINEL = LENGTH_MASK;
        static final int MAX_SLABS = 1 << (64 - OFFSET_BITS - LENGTH_BITS); // 65,536 slabs (1 TiB)
        private static final long ESTIMATED_BYTES_PER_INODE = 48L;

        // Contiguous slabs holding raw protobuf INode payloads
        private final byte[][] slabs;
        // Sorted INode IDs for O(log N) binary search
        private final long[] inodeIds;
        // Packed (slabIdx:16 | offset:24 | length:24) aligned with inodeIds
        private final long[] packedPositions;
        private final INode rootInode;

        ContiguousINodesRepository(byte[][] slabs, long[] inodeIds, long[] packedPositions)
                throws InvalidProtocolBufferException {
            this.slabs = slabs;
            this.inodeIds = inodeIds;
            this.packedPositions = packedPositions;
            int rootIdx = Arrays.binarySearch(inodeIds, INodeId.ROOT_INODE_ID);
            this.rootInode = rootIdx >= 0 ? parseInodeAtIndex(rootIdx) : null;
        }

        static long packPosition(int slabIdx, int offset, int length) {
            int encodedLength = length >= OVERSIZED_LENGTH_SENTINEL ? OVERSIZED_LENGTH_SENTINEL : length;
            return ((long) slabIdx << (OFFSET_BITS + LENGTH_BITS))
                    | ((long) offset << LENGTH_BITS)
                    | (encodedLength & 0xFFFFFFL);
        }

        static class Builder implements INodesRepositoryBuilder {
            private final int maxSlabSize;

            Builder() {
                this(DEFAULT_MAX_SLAB_SIZE);
            }

            Builder(int maxSlabSize) {
                if (maxSlabSize <= 0 || maxSlabSize > DEFAULT_MAX_SLAB_SIZE) {
                    throw new IllegalArgumentException(
                            "maxSlabSize must be in (0, " + DEFAULT_MAX_SLAB_SIZE + "], got " + maxSlabSize);
                }
                this.maxSlabSize = maxSlabSize;
            }

            @Override
            public INodesRepository build(FsImageProto.INodeSection s, InputStream in, long length) throws IOException {
                long start = System.currentTimeMillis();
                // Check for overflow before allocating arrays
                if (s.getNumInodes() > Integer.MAX_VALUE) {
                    throw new IOException("Number of inodes " + s.getNumInodes() + " exceeds Integer.MAX_VALUE");
                }
                int numInodes = (int) s.getNumInodes(); // Ok to downcast, checked above
                if (numInodes == 0) {
                    return new ContiguousINodesRepository(new byte[0][], new long[0], new long[0]);
                }

                long estimatedBytes = Math.max(length, numInodes * ESTIMATED_BYTES_PER_INODE);
                int initialSlabSize = (int) Math.min(maxSlabSize, Math.max(MIN_SLAB_SIZE, estimatedBytes));
                List<byte[]> slabList = new ArrayList<>();
                byte[] curSlab = new byte[initialSlabSize];
                slabList.add(curSlab);
                int slabIdx = 0;
                int pos = 0;

                final long[] inodeIds = new long[numInodes];
                final long[] packedPositions = new long[numInodes];
                long prevId = Long.MIN_VALUE;
                boolean sorted = true;

                for (int i = 0; i < numInodes; ++i) {
                    int firstByte = in.read();
                    if (firstByte == -1) {
                        throw new EOFException("Unexpected EOF while reading inode " + i + " of " + numInodes);
                    }
                    int size = CodedInputStream.readRawVarint32(firstByte, in);
                    if (size >= OVERSIZED_LENGTH_SENTINEL || size > maxSlabSize) {
                        // Oversized INode gets its own dedicated slab so no INode ever spans slabs
                        if (pos == 0) {
                            curSlab = new byte[size];
                            slabList.set(slabIdx, curSlab);
                        } else {
                            slabIdx = allocateNewSlab(slabList, size);
                            curSlab = slabList.get(slabIdx);
                            pos = 0;
                        }
                        IOUtils.readFully(in, curSlab, 0, size);
                        long id = extractNodeId(curSlab, 0);
                        inodeIds[i] = id;
                        packedPositions[i] = packPosition(slabIdx, 0, size);
                        pos = size;
                        if (id < prevId) {
                            sorted = false;
                        }
                        prevId = id;
                        continue;
                    }

                    if (pos + size > curSlab.length) {
                        slabIdx = allocateNewSlab(slabList, maxSlabSize);
                        curSlab = slabList.get(slabIdx);
                        pos = 0;
                    }
                    IOUtils.readFully(in, curSlab, pos, size);
                    long id = extractNodeId(curSlab, pos);
                    inodeIds[i] = id;
                    packedPositions[i] = packPosition(slabIdx, pos, size);
                    if (id < prevId) {
                        sorted = false;
                    }
                    prevId = id;
                    pos += size;
                }

                // Trim final slab if unused tail is significant (>12.5% and >4 KiB)
                if (curSlab.length - pos > Math.max(MIN_SLAB_SIZE, curSlab.length >>> 3)) {
                    slabList.set(slabIdx, Arrays.copyOf(curSlab, pos));
                }

                LOG.debug("Loaded {} inodes into {} slab(s) [{}ms] of length {} bytes",
                        numInodes, slabList.size(), System.currentTimeMillis() - start, length);

                if (!sorted) {
                    start = System.currentTimeMillis();
                    sortInodes(inodeIds, packedPositions);
                    LOG.debug("Sorted {} inodes [{}ms]", numInodes, System.currentTimeMillis() - start);
                } else {
                    LOG.debug("Skipped sorting {} already-sorted inodes", numInodes);
                }

                return new ContiguousINodesRepository(slabList.toArray(new byte[0][]), inodeIds, packedPositions);
            }

            private static int allocateNewSlab(List<byte[]> slabList, int size) throws IOException {
                int nextIdx = slabList.size();
                if (nextIdx >= MAX_SLABS) {
                    throw new IOException("Number of inode slabs exceeds maximum supported " + MAX_SLABS);
                }
                slabList.add(new byte[size]);
                return nextIdx;
            }

            protected void sortInodes(long[] inodeIds, long[] packedPositions) {
                LongArrays.quickSort(inodeIds, packedPositions);
            }
        }

        static class ParallelBuilder extends Builder {
            static final int PARALLEL_SORT_THRESHOLD = 16_384;

            ParallelBuilder() {
                super();
            }

            ParallelBuilder(int maxSlabSize) {
                super(maxSlabSize);
            }

            @Override
            protected void sortInodes(long[] inodeIds, long[] packedPositions) {
                if (inodeIds.length >= PARALLEL_SORT_THRESHOLD) {
                    LongArrays.parallelQuickSort(inodeIds, packedPositions);
                } else {
                    super.sortInodes(inodeIds, packedPositions);
                }
            }
        }

        private INode parseInodeAtIndex(int idx) throws InvalidProtocolBufferException {
            long packed = packedPositions[idx];
            int slabIdx = (int) (packed >>> (OFFSET_BITS + LENGTH_BITS));
            int offset = (int) ((packed >>> LENGTH_BITS) & OFFSET_MASK);
            int len = (int) (packed & LENGTH_MASK);
            byte[] slab = slabs[slabIdx];
            if (len == OVERSIZED_LENGTH_SENTINEL) {
                len = slab.length;
            }
            return INODE_PARSER.parseFrom(slab, offset, len);
        }

        private INode parseInodeById(final long inodeId) throws InvalidProtocolBufferException {
            int idx = Arrays.binarySearch(inodeIds, inodeId);
            if (idx < 0) {
                throw new IllegalArgumentException("Can not find inode by id " + inodeId);
            }
            return parseInodeAtIndex(idx);
        }

        @Override
        public INode getInode(long inodeId) throws IOException {
            if (INodeId.ROOT_INODE_ID == inodeId && rootInode != null) {
                return rootInode;
            }
            return parseInodeById(inodeId);
        }

        @Override
        public int getSize() {
            return inodeIds.length;
        }

        int getSlabCount() {
            return slabs.length;
        }

        private static long extractNodeId(byte[] buf, int offset) {
            // Pretty much of a hack, as Protobuf 2.5 does not partial parsing
            // In a micro benchmark, it is several times(!) faster than
            // FsImageProto.INodeSection.INode.parseFrom(o2).getId()
            // - obviously, there are fewer instances created and less unmarshalling involved.

            // INode wire format:
            // tag 8
            // enum
            // tag 16
            // id (long)

            // Even more optimized, no direct object creation such as CodedInputStream:
            // Extracted from CodedInputStream.readRawVarint64()
            int bufferPos = offset + 3; /* tag + enum + tag */
            int shift = 0;
            long result = 0;
            while (shift < 64) {
                final byte b = buf[bufferPos++];
                result |= (long) (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    return result;
                }
                shift += 7;
            }
            throw new IllegalArgumentException("Malformed Varint at pos " + (offset + 3) + " : ["
                    + buf[offset + 3] + "," + buf[offset + 4] + "," + buf[offset + 5] + "," + buf[offset + 6] + "]");
        }
    }

    private FileSummary.Section findSectionByName(
            List<FileSummary.Section> sectionList, SectionName sectionName) {
        // Section list is ~ 10 elements, so no map for efficient lookup required
        for (FileSummary.Section section : sectionList) {
            if (sectionName.name().equals(section.getName())) {
                return section;
            }
        }
        throw new IllegalStateException("No such section of name " + sectionName + " found in " +
                sectionList.stream().map(FileSummary.Section::getName).collect(Collectors.joining(", ")));
    }

    @FunctionalInterface
    private interface IOFunction<R> {
        R apply(InputStream t, long length) throws IOException;
    }

    private <T> T loadSection(FileInputStream fin,
                              String codec,
                              FileSummary.Section section,
                              IOFunction<T> f) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("Loading fsimage section {} of {} bytes", section.getName(), section.getLength());
        }
        long startTime = System.currentTimeMillis();
        try {
            FileChannel fc = fin.getChannel();
            fc.position(section.getOffset());

            // Min 8 KiB, max 1024 KiB buffer
            final int bufferSize = Math.max(
                    (int) Math.min(section.getLength(), 1024L * 1024L /* 1024KiB */),
                    8 * 1024 /* 8KiB */);
            InputStream is = FSImageUtil.wrapInputStreamForCompression(new Configuration(), codec,
                    new FastBufferedInputStream(new LimitInputStream(fin, section.getLength()), bufferSize));

            final T apply = f.apply(is, section.getLength());
            LOG.debug("Loaded fsimage section {} in {}ms", section.getName(), System.currentTimeMillis() - startTime);
            return apply;
        } catch (Throwable ex) { // Can be IOException or NoClassDefFoundError
            throw new IllegalStateException("Can not load fsimage section " + section.getName(), ex);
        }
    }

    /**
     * Load fsimage into the memory.
     *
     * @param file the filepath of the fsimage to load.
     * @return FSImageLoader
     * @throws IOException if failed to load fsimage.
     */
    public FsImageData load(RandomAccessFile file) throws IOException {
        if (!FSImageUtil.checkFileFormat(file)) {
            throw new IOException("Unrecognized FSImage format (no magic header?)");
        }

        FileSummary summary = FSImageUtil.loadSummary(file);
        String codec = summary.getCodec();
        try (FileInputStream fin = new FileInputStream(file.getFD())) {
            // Section list only
            final List<FileSummary.Section> sectionsList = summary.getSectionsList();

            FileSummary.Section sectionStringTable = findSectionByName(sectionsList, SectionName.STRING_TABLE);
            StringTable stringTable = loadSection(fin, codec, sectionStringTable, this::loadStringTable);

            FileSummary.Section sectionInodeRef = findSectionByName(sectionsList, SectionName.INODE_REFERENCE);
            ImmutableLongArray refIdList = loadSection(fin, codec, sectionInodeRef, this::loadINodeReferenceSection);

            FileSummary.Section sectionInode = findSectionByName(sectionsList, SectionName.INODE);
            INodesRepository inodes = loadSection(fin, codec, sectionInode, this::loadINodeSection); // SLOW!!!

            FileSummary.Section sectionInodeDir = findSectionByName(sectionsList, SectionName.INODE_DIR);

            Long2ObjectLinkedOpenHashMap<long[]> dirMap = loadSection(fin, codec, sectionInodeDir,
                    (InputStream is, long length) -> loadINodeDirectorySection(is, refIdList)); // SLOW!!!

            return new FsImageData(stringTable, inodes, dirMap);
        }
    }

    private Long2ObjectLinkedOpenHashMap<long[]> loadINodeDirectorySection(InputStream in, ImmutableLongArray refIdList)
            throws IOException {
        Long2ObjectLinkedOpenHashMap<long[]> dirs = new Long2ObjectLinkedOpenHashMap<>(512 * 1024 /* 512K */);
        dirs.defaultReturnValue(new long[0] /* Empty array, to avoid null */);
        while (true) {
            FsImageProto.INodeDirectorySection.DirEntry e =
                    FsImageProto.INodeDirectorySection.DirEntry.parseDelimitedFrom(in);
            // note that in is a LimitedInputStream
            if (e == null) {
                break;
            }

            final int childrenCount = e.getChildrenCount();
            final long[] l = new long[childrenCount + e.getRefChildrenCount()];
            for (int i = 0; i < childrenCount; ++i) {
                l[i] = e.getChildren(i);
            }
            for (int i = childrenCount; i < l.length; i++) {
                int refId = e.getRefChildren(i - childrenCount);
                l[i] = refIdList.get(refId);
            }
            dirs.put(e.getParent(), l);
        }
        LOG.debug("Loaded {} directories", dirs.size());
        return dirs;
    }

    private ImmutableLongArray loadINodeReferenceSection(InputStream in, long length) throws IOException {
        ImmutableLongArray.Builder builder = ImmutableLongArray.builder(2048);
        while (true) {
            FsImageProto.INodeReferenceSection.INodeReference e =
                    FsImageProto.INodeReferenceSection.INodeReference
                            .parseDelimitedFrom(in);
            if (e == null) {
                break;
            }
            builder.add(e.getReferredId());
        }
        final ImmutableLongArray array = builder.build();
        LOG.debug("Loaded {} inode references of size {} bytes", array.length(), length);
        return array;
    }

    // Slow
    private INodesRepository loadINodeSection(InputStream in, long length) throws IOException {
        FsImageProto.INodeSection s = FsImageProto.INodeSection
                .parseDelimitedFrom(in);
        return this.loadingStrategy.createInodeRepositoryBuilder().build(s, in, length);
    }

    StringTable loadStringTable(InputStream in, long length) throws IOException {
        FsImageProto.StringTableSection s = FsImageProto.StringTableSection.parseDelimitedFrom(in);
        StringTable stringTable =
                newStringTable(s.getNumEntry(), s.getMaskBits());
        for (int i = 0; i < s.getNumEntry(); ++i) {
            FsImageProto.StringTableSection.Entry e = FsImageProto
                    .StringTableSection.Entry.parseDelimitedFrom(in);
            stringTable.put(e.getId(), e.getStr());
        }
        LOG.debug("Loaded {} strings into string table of length {} bytes", s.getNumEntry(), length);
        return stringTable;
    }

    public static class Builder {
        private LoadingStrategy loadingStrategy = ContiguousINodesRepository.Builder::new;

        interface LoadingStrategy {
            INodesRepositoryBuilder createInodeRepositoryBuilder();
        }

        public Builder parallel() {
            this.loadingStrategy = ContiguousINodesRepository.ParallelBuilder::new;
            return this;
        }

        public FsImageLoader build() {
            return new FsImageLoader(loadingStrategy);
        }
    }
}
