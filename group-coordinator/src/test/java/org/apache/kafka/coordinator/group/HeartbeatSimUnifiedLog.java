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

import org.apache.kafka.common.errors.OffsetOutOfRangeException;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MutableRecordBatch;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.LongConsumer;

/**
 * A segmented log in memory for the heartbeat simulation, following {@code UnifiedLog} and
 * {@code LocalLog} of the storage module:
 * <ul>
 *   <li>{@link #append}: the log assigns the offsets of the batch from the log end offset, as
 *       {@code LogValidator} does for a magic v2 batch. Before the append, the active segment
 *       rolls when the batch does not fit in {@code segment.bytes}, or when the batch is more
 *       than {@code segment.ms} (bounded by {@code max.compaction.lag.ms} for a compacted
 *       topic) after the first batch of the segment ({@code LogSegment#shouldRoll}). A batch
 *       never spans two segments, and the last segment is the active segment.</li>
 *   <li>{@link #read}: whole batches from the segment that holds the start offset, starting
 *       with the first batch whose last offset is at least the start offset, up to
 *       {@code maxBytes} but at least one batch ({@code LocalLog#read} with
 *       {@code minOneMessage}, {@code LogSegment#read}). When that segment has no such batch,
 *       the read moves to the next segment.</li>
 *   <li>{@link #truncateTo}: the segments above the offset are deleted and the segment that
 *       holds it loses its batches from the offset ({@code LocalLog#truncateTo}). As in
 *       {@code LogManager#truncateTo}, a truncation below the base offset of the active segment
 *       aborts the cleaning in progress and truncates the cleaner checkpoint to the base offset
 *       of the new active segment.</li>
 *   <li>{@link #replaceSegments}: the cleaner swaps in a cleaned segment for a group of
 *       segments ({@code LocalLog#replaceSegments}); a read after the swap sees the cleaned
 *       segment.</li>
 * </ul>
 * The log start offset never moves: the coordinator partition is compacted, not deleted.
 */
final class HeartbeatSimUnifiedLog implements HeartbeatSimLog {

    /** The configuration of the topic: segment.bytes and the compaction configs. */
    record Config(
        int segmentBytes,
        long segmentMs,
        double minCleanableRatio,
        long minCompactionLagMs,
        long maxCompactionLagMs,
        long deleteRetentionMs
    ) {
        /** LogConfig#maxSegmentMs for a compacted topic. */
        long maxSegmentMs() {
            return maxCompactionLagMs > 0 ? Math.min(maxCompactionLagMs, segmentMs) : segmentMs;
        }
    }

    /** One batch of a segment, with the fields of its header that the log uses. */
    record Batch(MemoryRecords records, long baseOffset, long lastOffset, int sizeInBytes, long maxTimestamp) {
        static Batch of(MemoryRecords records) {
            MutableRecordBatch batch = records.batches().iterator().next();
            return new Batch(records, batch.baseOffset(), batch.lastOffset(), batch.sizeInBytes(), batch.maxTimestamp());
        }

        long nextOffset() {
            return lastOffset + 1;
        }

        RecordBatch header() {
            return records.batches().iterator().next();
        }
    }

    /** A segment: its base offset and its batches. */
    static final class Segment {
        final long baseOffset;
        final List<Batch> batches = new ArrayList<>();
        int size;

        Segment(long baseOffset) {
            this.baseOffset = baseOffset;
        }

        void add(Batch batch) {
            batches.add(batch);
            size += batch.sizeInBytes();
        }

        /** LogSegment#largestTimestamp. */
        long largestTimestamp() {
            return batches.stream().mapToLong(Batch::maxTimestamp).max().orElse(RecordBatch.NO_TIMESTAMP);
        }

        /** LogSegment#getFirstBatchTimestamp: the max timestamp of the first batch. */
        long firstBatchTimestamp() {
            return batches.isEmpty() || batches.get(0).maxTimestamp() < 0 ? Long.MAX_VALUE : batches.get(0).maxTimestamp();
        }

        /** The index of the first batch whose last offset is at least the offset, or -1. */
        int indexOf(long offset) {
            for (int i = 0; i < batches.size(); i++) {
                if (batches.get(i).lastOffset() >= offset) return i;
            }
            return -1;
        }

        /** The batches of the segment as one buffer, as the segment file holds them. */
        MemoryRecords records() {
            ByteBuffer buffer = ByteBuffer.allocate(size);
            batches.forEach(batch -> buffer.put(batch.records().buffer()));
            buffer.flip();
            return MemoryRecords.readableRecords(buffer);
        }

        @Override
        public String toString() {
            return "Segment(baseOffset=" + baseOffset + ", batches=" + batches.size() + ", size=" + size + ")";
        }
    }

    private final Config config;
    private final TreeMap<Long, Segment> segments = new TreeMap<>();
    private long logEndOffset;
    private long highWatermark;
    private LongConsumer truncationListener = activeSegmentBaseOffset -> { };

    HeartbeatSimUnifiedLog(Config config) {
        this.config = config;
        segments.put(0L, new Segment(0L));
    }

    Config config() {
        return config;
    }

    /**
     * Sets what happens when a truncation goes below the base offset of the active segment: the
     * listener receives the base offset of the new active segment.
     */
    void onTruncationBelowActiveSegment(LongConsumer listener) {
        this.truncationListener = listener;
    }

    @Override
    public long append(MemoryRecords records) {
        // LogValidator: the offsets of a v2 batch are assigned in place, from the log end offset.
        ByteBuffer copy = ByteBuffer.allocate(records.sizeInBytes());
        copy.put(records.buffer());
        copy.flip();
        MemoryRecords validated = MemoryRecords.readableRecords(copy);
        long baseOffset = logEndOffset;
        long nextOffset = logEndOffset;
        long maxTimestamp = RecordBatch.NO_TIMESTAMP;
        for (MutableRecordBatch batch : validated.batches()) {
            if (batch.magic() != RecordBatch.MAGIC_VALUE_V2) throw new IllegalArgumentException("Only magic v2 batches are supported");
            batch.setLastOffset(nextOffset + batch.lastOffset() - batch.baseOffset());
            nextOffset = batch.nextOffset();
            maxTimestamp = Math.max(maxTimestamp, batch.maxTimestamp());
        }
        if (nextOffset == baseOffset) throw new IllegalArgumentException("Empty append");

        maybeRoll(validated.sizeInBytes(), maxTimestamp);
        Segment active = activeSegment();
        for (MemoryRecords batch : splitBatches(validated)) active.add(Batch.of(batch));
        logEndOffset = nextOffset;
        return baseOffset;
    }

    /**
     * UnifiedLog#maybeRoll with LogSegment#shouldRoll. Rolling an empty active segment at the log
     * end offset replaces it with an empty segment with the same base offset, so it is a no-op.
     */
    private void maybeRoll(int messagesSize, long maxTimestampInMessages) {
        Segment active = activeSegment();
        if (active.size == 0) return;
        long firstTimestamp = active.firstBatchTimestamp();
        boolean reachedRollMs = firstTimestamp != Long.MAX_VALUE && maxTimestampInMessages - firstTimestamp > config.maxSegmentMs();
        if (active.size > config.segmentBytes() - messagesSize || reachedRollMs) {
            segments.put(logEndOffset, new Segment(logEndOffset));
        }
    }

    @Override
    public long logStartOffset() {
        return segments.firstKey();
    }

    @Override
    public long logEndOffset() {
        return logEndOffset;
    }

    @Override
    public long highWatermark() {
        return highWatermark;
    }

    @Override
    public void updateHighWatermark(long offset) {
        long bounded = Math.min(offset, logEndOffset);
        if (bounded > highWatermark) highWatermark = bounded;
    }

    @Override
    public void truncateTo(long offset) {
        if (offset < highWatermark) {
            throw new IllegalArgumentException("Truncation to " + offset + " below the high watermark " + highWatermark);
        }
        if (offset >= logEndOffset) return;
        boolean belowActiveSegment = offset < activeSegment().baseOffset;
        // LocalLog#truncateTo
        segments.tailMap(offset, false).clear();
        Segment segment = segments.floorEntry(offset).getValue();
        int index = segment.indexOf(offset);
        if (index >= 0) {
            if (segment.batches.get(index).baseOffset() < offset) {
                throw new IllegalArgumentException("Truncation to " + offset + " inside a batch");
            }
            List<Batch> kept = new ArrayList<>(segment.batches.subList(0, index));
            segment.batches.clear();
            segment.size = 0;
            kept.forEach(segment::add);
        }
        logEndOffset = offset;
        if (belowActiveSegment) truncationListener.accept(activeSegment().baseOffset);
    }

    @Override
    public Records read(long startOffset, int maxBytes) {
        if (startOffset > logEndOffset || startOffset < logStartOffset()) {
            throw new OffsetOutOfRangeException("Received request for offset " + startOffset + ", but the log is [" +
                logStartOffset() + ", " + logEndOffset + ")");
        }
        if (startOffset == logEndOffset) return MemoryRecords.EMPTY;
        Map.Entry<Long, Segment> entry = segments.floorEntry(startOffset);
        while (entry != null) {
            Segment segment = entry.getValue();
            int index = segment.indexOf(startOffset);
            if (index >= 0) {
                List<Batch> batches = new ArrayList<>();
                int bytes = 0;
                for (int i = index; i < segment.batches.size(); i++) {
                    Batch batch = segment.batches.get(i);
                    if (!batches.isEmpty() && bytes + batch.sizeInBytes() > maxBytes) break;
                    batches.add(batch);
                    bytes += batch.sizeInBytes();
                }
                ByteBuffer buffer = ByteBuffer.allocate(bytes);
                batches.forEach(batch -> buffer.put(batch.records().buffer()));
                buffer.flip();
                return MemoryRecords.readableRecords(buffer);
            }
            entry = segments.higherEntry(entry.getKey());
        }
        return MemoryRecords.EMPTY;
    }

    // ---------------------------------------------------------------------------------------------
    // Segments, for the cleaner.
    // ---------------------------------------------------------------------------------------------

    Segment activeSegment() {
        return segments.lastEntry().getValue();
    }

    /** The segments, the active segment last. */
    List<Segment> segments() {
        return List.copyOf(segments.values());
    }

    /**
     * UnifiedLog#logSegments(from, to): the segments from the one that holds {@code from} to the
     * one that holds {@code to - 1}.
     */
    List<Segment> segments(long from, long to) {
        if (from == to) return List.of();
        if (to < from) throw new IllegalArgumentException("Invalid range [" + from + ", " + to + ")");
        Long floor = segments.floorKey(from);
        return List.copyOf((floor != null ? segments.subMap(floor, to) : segments.headMap(to)).values());
    }

    /** UnifiedLog#nonActiveLogSegmentsFrom. */
    List<Segment> nonActiveSegmentsFrom(long from) {
        long activeBaseOffset = activeSegment().baseOffset;
        if (from > activeBaseOffset) return List.of();
        return segments(from, activeBaseOffset);
    }

    /**
     * LocalLog#replaceSegments: the cleaned segment takes the place of the segments it was
     * cleaned from. It has the base offset of the first of them.
     */
    void replaceSegments(Segment cleaned, List<Segment> oldSegments) {
        if (oldSegments.isEmpty() || cleaned.baseOffset != oldSegments.get(0).baseOffset) {
            throw new IllegalArgumentException("The cleaned segment must have the base offset of the first segment");
        }
        for (Segment old : oldSegments) {
            if (segments.get(old.baseOffset) != old) {
                throw new IllegalStateException("Segment " + old + " is not in the log");
            }
            if (old == activeSegment()) throw new IllegalStateException("The active segment is never cleaned");
        }
        oldSegments.forEach(old -> segments.remove(old.baseOffset));
        segments.put(cleaned.baseOffset, cleaned);
    }

    /** Splits records into one {@link MemoryRecords} per batch. */
    static List<MemoryRecords> splitBatches(MemoryRecords records) {
        List<MemoryRecords> batches = new ArrayList<>();
        for (MutableRecordBatch batch : records.batches()) {
            ByteBuffer buffer = ByteBuffer.allocate(batch.sizeInBytes());
            batch.writeTo(buffer);
            buffer.flip();
            batches.add(MemoryRecords.readableRecords(buffer));
        }
        return Collections.unmodifiableList(batches);
    }

    @Override
    public String toString() {
        return "HeartbeatSimUnifiedLog(segments=" + segments.values() + ", logEndOffset=" + logEndOffset +
            ", highWatermark=" + highWatermark + ")";
    }
}
