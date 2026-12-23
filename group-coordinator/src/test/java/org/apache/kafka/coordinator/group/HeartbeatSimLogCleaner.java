/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.coordinator.group;

import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MutableRecordBatch;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.storage.internals.log.OffsetMap;
import org.apache.kafka.storage.internals.log.SkimpyOffsetMap;

import java.nio.ByteBuffer;
import java.security.DigestException;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * The log cleaner of the heartbeat simulation, for one {@link HeartbeatSimUnifiedLog}. It follows
 * {@code LogCleanerManager} for the choice of the log and the cleanable range, and {@code Cleaner}
 * for the cleaning itself, which the simulation drives step by step on its clock:
 * <ol>
 *   <li>{@link #startCleaning}: {@code LogCleanerManager#grabFilthiestCompactedLog} and the first
 *       half of {@code Cleaner#doClean}. The dirty section runs from the cleaner checkpoint to the
 *       first uncleanable offset, the base offset of the segment that holds the minimum of the
 *       high watermark, the base offset of the active segment and the base offset of the first
 *       segment within {@code min.compaction.lag.ms} ({@code cleanableOffsets},
 *       {@code calculateCleanableBytes}). The log is cleaned when its dirty ratio is above
 *       {@code min.cleanable.dirty.ratio}, or when a dirty segment is older than
 *       {@code max.compaction.lag.ms}. The cleaning builds the offset map over the dirty section
 *       ({@code buildOffsetMap}) with the real {@link SkimpyOffsetMap}: when the map holds
 *       {@code slots * load factor} keys, the next keyed record stops it, even if its key is in the
 *       map. The cleaning ends after the last record put or the last batch fully mapped, which may
 *       be inside a batch; without a full map, it ends at the first uncleanable offset. The
 *       segments below that end offset are then grouped by size ({@code groupSegmentsBySize}).</li>
 *   <li>{@link Cleaning#cleanNextGroup}: {@code Cleaner#cleanSegments} for one group. Each batch
 *       is rewritten with {@link MemoryRecords#filterTo} and the filter of {@code Cleaner#cleanInto}:
 *       a record past the end of the offset map is kept; a record below it is kept when it is the
 *       latest for its key and has a value, or is a tombstone whose batch has no delete horizon or
 *       a delete horizon after the start of the cleaning. A rewritten batch that keeps a tombstone
 *       gets the delete horizon {@code start + delete.retention.ms} if it has none. An empty batch is
 *       removed, unless it is the last batch before the high watermark. The cleaned segment is
 *       swapped in right away, so a cleaning is not atomic across groups.</li>
 *   <li>{@link Cleaning#done}: {@code LogCleanerManager#doneCleaning} moves the cleaner checkpoint
 *       to the end offset, unless a truncation aborted the cleaning.</li>
 * </ol>
 * The coordinator partition has no transactions and no producer ids, so the parts of the cleaner
 * for aborted transactions, transaction markers and producer state are left out.
 */
final class HeartbeatSimLogCleaner {

    /** log.cleaner.io.buffer.load.factor */
    static final double DUP_BUFFER_LOAD_FACTOR = 0.9;

    private final HeartbeatSimUnifiedLog log;
    private final OffsetMap offsetMap;
    private final int maxDesiredMapSize;
    private long checkpoint = -1;
    private Cleaning inProgress;

    /**
     * @param offsetMapSlots The slots of the offset map: log.cleaner.dedupe.buffer.size divided by
     *                       the 24 bytes of an entry.
     */
    HeartbeatSimLogCleaner(HeartbeatSimUnifiedLog log, int offsetMapSlots) {
        this.log = log;
        try {
            this.offsetMap = new SkimpyOffsetMap(offsetMapSlots * 24);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        this.maxDesiredMapSize = (int) (offsetMap.slots() * DUP_BUFFER_LOAD_FACTOR);
        if (maxDesiredMapSize < 1) throw new IllegalArgumentException("The offset map is too small");
        log.onTruncationBelowActiveSegment(this::abortAndTruncateCheckpoint);
    }

    /** The number of keys that the offset map holds before it is full. */
    int offsetMapCapacity() {
        return maxDesiredMapSize;
    }

    /** The cleaner checkpoint, or -1 before the first cleaning. */
    long checkpoint() {
        return checkpoint;
    }

    Optional<Cleaning> inProgress() {
        return Optional.ofNullable(inProgress);
    }

    /**
     * LogCleanerManager#cleanableOffsets: the first dirty offset and the first uncleanable offset.
     */
    long[] cleanableOffsets(long now) {
        long logStartOffset = log.logStartOffset();
        long checkpointDirtyOffset = checkpoint < 0 ? logStartOffset : checkpoint;
        long firstDirtyOffset = checkpointDirtyOffset < logStartOffset || checkpointDirtyOffset > log.logEndOffset() ?
            logStartOffset : checkpointDirtyOffset;
        if (firstDirtyOffset != checkpointDirtyOffset) checkpoint = firstDirtyOffset;

        long firstUncleanableDirtyOffset = Math.min(log.highWatermark(), log.activeSegment().baseOffset);
        long minCompactionLagMs = Math.max(log.config().minCompactionLagMs(), 0L);
        if (minCompactionLagMs > 0) {
            for (HeartbeatSimUnifiedLog.Segment segment : log.nonActiveSegmentsFrom(firstDirtyOffset)) {
                if (segment.largestTimestamp() > now - minCompactionLagMs) {
                    firstUncleanableDirtyOffset = Math.min(firstUncleanableDirtyOffset, segment.baseOffset);
                    break;
                }
            }
        }
        return new long[] {firstDirtyOffset, Math.max(firstDirtyOffset, firstUncleanableDirtyOffset)};
    }

    /**
     * Starts a cleaning if the log needs one and none is in progress: grabFilthiestCompactedLog,
     * then buildOffsetMap and groupSegmentsBySize.
     */
    Optional<Cleaning> startCleaning(long now) {
        if (inProgress != null) return Optional.empty();
        long[] offsets = cleanableOffsets(now);
        long firstDirtyOffset = offsets[0];
        // LogToClean: the first uncleanable offset is the base offset of the segment that holds it.
        List<HeartbeatSimUnifiedLog.Segment> nonActive = log.nonActiveSegmentsFrom(offsets[1]);
        long firstUncleanableOffset = nonActive.isEmpty() ? log.activeSegment().baseOffset : nonActive.get(0).baseOffset;
        long cleanBytes = log.segments(-1, firstDirtyOffset).stream().mapToLong(s -> s.size).sum();
        long cleanableBytes = log.segments(Math.min(firstDirtyOffset, firstUncleanableOffset), firstUncleanableOffset)
            .stream().mapToLong(s -> s.size).sum();
        long totalBytes = cleanBytes + cleanableBytes;
        if (totalBytes == 0) return Optional.empty();
        double cleanableRatio = (double) cleanableBytes / totalBytes;
        boolean needCompactionNow = maxCompactionDelay(firstDirtyOffset, now) > 0;
        if (!((needCompactionNow && cleanableBytes > 0) || cleanableRatio > log.config().minCleanableRatio())) {
            return Optional.empty();
        }

        boolean full;
        try {
            full = buildOffsetMap(firstDirtyOffset, firstUncleanableOffset);
        } catch (DigestException e) {
            throw new IllegalStateException(e);
        }
        long endOffset = offsetMap.latestOffset() + 1;
        List<List<HeartbeatSimUnifiedLog.Segment>> groups = groupSegmentsBySize(log.segments(0, endOffset), log.config().segmentBytes());
        inProgress = new Cleaning(now, firstDirtyOffset, firstUncleanableOffset, endOffset, full, groups);
        return Optional.of(inProgress);
    }

    /** LogCleanerManager#maxCompactionDelay. */
    private long maxCompactionDelay(long firstDirtyOffset, long now) {
        long earliest = log.nonActiveSegmentsFrom(firstDirtyOffset).stream()
            .mapToLong(HeartbeatSimUnifiedLog.Segment::firstBatchTimestamp)
            .filter(timestamp -> timestamp > 0)
            .min()
            .orElse(Long.MAX_VALUE);
        long cleanUntilTime = now - Math.max(log.config().maxCompactionLagMs(), 0L);
        return earliest < cleanUntilTime ? cleanUntilTime - earliest : 0L;
    }

    /**
     * Cleaner#buildOffsetMap and buildOffsetMapForSegment.
     *
     * @return Whether the offset map is full.
     */
    private boolean buildOffsetMap(long start, long end) throws DigestException {
        offsetMap.clear();
        List<HeartbeatSimUnifiedLog.Segment> dirty = log.segments(start, end);
        for (int i = 0; i < dirty.size(); i++) {
            long nextSegmentStartOffset = i + 1 < dirty.size() ? dirty.get(i + 1).baseOffset : end;
            for (HeartbeatSimUnifiedLog.Batch stored : dirty.get(i).batches) {
                RecordBatch batch = stored.header();
                for (Record record : batch) {
                    if (record.hasKey() && record.offset() >= start) {
                        if (offsetMap.size() < maxDesiredMapSize) {
                            offsetMap.put(record.key(), record.offset());
                        } else {
                            return true;
                        }
                    }
                }
                if (batch.lastOffset() >= start) offsetMap.updateLatestOffset(batch.lastOffset());
            }
            // In the case of offsets gap, fast forward to latest expected offset in this segment.
            offsetMap.updateLatestOffset(nextSegmentStartOffset - 1L);
        }
        return false;
    }

    /**
     * Cleaner#groupSegmentsBySize: consecutive segments whose total size is at most
     * segment.bytes. The index sizes and the offset range never limit a group here.
     */
    static List<List<HeartbeatSimUnifiedLog.Segment>> groupSegmentsBySize(List<HeartbeatSimUnifiedLog.Segment> segments, int maxSize) {
        List<List<HeartbeatSimUnifiedLog.Segment>> grouped = new ArrayList<>();
        int i = 0;
        while (i < segments.size()) {
            List<HeartbeatSimUnifiedLog.Segment> group = new ArrayList<>();
            group.add(segments.get(i));
            long logSize = segments.get(i).size;
            i++;
            while (i < segments.size() && logSize + segments.get(i).size <= maxSize) {
                group.add(segments.get(i));
                logSize += segments.get(i).size;
                i++;
            }
            grouped.add(group);
        }
        return grouped;
    }

    /**
     * LogManager#truncateTo: a truncation below the base offset of the active segment aborts the
     * cleaning in progress, and truncates the checkpoint to the base offset of the new active
     * segment.
     */
    private void abortAndTruncateCheckpoint(long activeSegmentBaseOffset) {
        if (inProgress != null) inProgress.aborted = true;
        if (checkpoint > activeSegmentBaseOffset) checkpoint = activeSegmentBaseOffset;
    }

    /**
     * A cleaning in progress: its offset map is built, and its segment groups are swapped in one
     * at a time.
     */
    final class Cleaning {
        final long startMs;
        final long firstDirtyOffset;
        final long firstUncleanableOffset;
        final long endOffset;
        final boolean offsetMapFull;
        private final List<List<HeartbeatSimUnifiedLog.Segment>> groups;
        private int nextGroup;
        private boolean aborted;
        private boolean done;
        private int recordsRemoved;
        private int tombstonesRemoved;
        private int batchesRemoved;
        private int deleteHorizonsSet;

        private Cleaning(
            long startMs,
            long firstDirtyOffset,
            long firstUncleanableOffset,
            long endOffset,
            boolean offsetMapFull,
            List<List<HeartbeatSimUnifiedLog.Segment>> groups
        ) {
            this.startMs = startMs;
            this.firstDirtyOffset = firstDirtyOffset;
            this.firstUncleanableOffset = firstUncleanableOffset;
            this.endOffset = endOffset;
            this.offsetMapFull = offsetMapFull;
            this.groups = groups;
        }

        boolean hasNextGroup() {
            return !aborted && !done && nextGroup < groups.size();
        }

        int groups() {
            return groups.size();
        }

        boolean aborted() {
            return aborted;
        }

        int recordsRemoved() {
            return recordsRemoved;
        }

        int tombstonesRemoved() {
            return tombstonesRemoved;
        }

        int batchesRemoved() {
            return batchesRemoved;
        }

        int deleteHorizonsSet() {
            return deleteHorizonsSet;
        }

        /** The base offsets of the segments of the next group. */
        List<Long> nextGroupBaseOffsets() {
            return groups.get(nextGroup).stream().map(s -> s.baseOffset).toList();
        }

        /**
         * Cleaner#cleanSegments for the next group, then the swap.
         *
         * @return The offsets of the tombstones that the group lost.
         */
        List<Long> cleanNextGroup() {
            if (!hasNextGroup()) throw new IllegalStateException("No group to clean");
            List<HeartbeatSimUnifiedLog.Segment> group = groups.get(nextGroup++);
            HeartbeatSimUnifiedLog.Segment cleaned = new HeartbeatSimUnifiedLog.Segment(group.get(0).baseOffset);
            List<Long> removedTombstones = new ArrayList<>();
            for (HeartbeatSimUnifiedLog.Segment segment : group) {
                MemoryRecords source = segment.records();
                MemoryRecords.FilterResult result = source.filterTo(
                    new CleanerFilter(startMs, log.config().deleteRetentionMs(), log.highWatermark()),
                    ByteBuffer.allocate(source.sizeInBytes()),
                    BufferSupplier.NO_CACHING,
                    Records.SOFT_MAX_ARRAY_LENGTH
                );
                ByteBuffer output = result.outputBuffer();
                output.flip();
                MemoryRecords retained = MemoryRecords.readableRecords(output);
                removedTombstones.addAll(countRemoved(source, retained));
                for (MemoryRecords batch : HeartbeatSimUnifiedLog.splitBatches(retained)) {
                    cleaned.add(HeartbeatSimUnifiedLog.Batch.of(batch));
                }
            }
            log.replaceSegments(cleaned, group);
            return removedTombstones;
        }

        private List<Long> countRemoved(MemoryRecords source, MemoryRecords retained) {
            int sourceRecords = 0;
            int sourceBatches = 0;
            int sourceHorizons = 0;
            Set<Long> tombstones = new TreeSet<>();
            for (MutableRecordBatch batch : source.batches()) {
                sourceBatches++;
                if (batch.deleteHorizonMs().isPresent()) sourceHorizons++;
                for (Record record : batch) {
                    sourceRecords++;
                    if (!record.hasValue()) tombstones.add(record.offset());
                }
            }
            for (MutableRecordBatch batch : retained.batches()) {
                sourceBatches--;
                if (batch.deleteHorizonMs().isPresent()) sourceHorizons--;
                for (Record record : batch) {
                    sourceRecords--;
                    tombstones.remove(record.offset());
                }
            }
            recordsRemoved += sourceRecords;
            tombstonesRemoved += tombstones.size();
            batchesRemoved += sourceBatches;
            deleteHorizonsSet -= sourceHorizons;
            return List.copyOf(tombstones);
        }

        /** LogCleanerManager#doneCleaning: the checkpoint moves to the end offset unless the cleaning was aborted. */
        void done() {
            if (done) return;
            done = true;
            if (!aborted) checkpoint = endOffset;
            inProgress = null;
        }

        @Override
        public String toString() {
            return "Cleaning(dirty=[" + firstDirtyOffset + ", " + firstUncleanableOffset + "), endOffset=" + endOffset +
                (offsetMapFull ? ", offset map full" : "") + ", groups=" + groups.size() + ")";
        }
    }

    /**
     * The filter of Cleaner#cleanInto for a log without transactions or producer ids.
     */
    private final class CleanerFilter extends MemoryRecords.RecordFilter {
        private final long highWatermark;

        CleanerFilter(long currentTime, long deleteRetentionMs, long highWatermark) {
            super(currentTime, deleteRetentionMs);
            this.highWatermark = highWatermark;
        }

        @Override
        protected BatchRetentionResult checkBatchRetention(RecordBatch batch) {
            // The last batch before the high watermark is kept even if empty, so that the last
            // offset information is not lost after cleaning.
            BatchRetention retention = batch.nextOffset() == highWatermark ? BatchRetention.RETAIN_EMPTY : BatchRetention.DELETE_EMPTY;
            return new BatchRetentionResult(retention, false);
        }

        @Override
        protected boolean shouldRetainRecord(RecordBatch batch, Record record) {
            if (batch.isControlBatch()) return true;
            // Cleaner#shouldRetainRecord
            if (record.offset() > offsetMap.latestOffset()) return true;
            if (!record.hasKey()) return false;
            long foundOffset;
            try {
                foundOffset = offsetMap.get(record.key());
            } catch (DigestException e) {
                throw new IllegalStateException(e);
            }
            boolean latestOffsetForKey = record.offset() >= foundOffset;
            boolean shouldRetainDeletes = batch.deleteHorizonMs().isEmpty() || currentTime < batch.deleteHorizonMs().getAsLong();
            return latestOffsetForKey && (record.hasValue() || shouldRetainDeletes);
        }
    }
}
