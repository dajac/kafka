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

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.OffsetOutOfRangeException;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.record.internal.SimpleRecord;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Hand-worked tests of the log and the log cleaner of the heartbeat simulation. Each record is
 * written {@code offset:key=value}, with {@code null} for a tombstone.
 */
public class HeartbeatSimLogTest {

    private static final long NO_LAG = 0L;

    // ---------------------------------------------------------------------------------------------
    // Segments.
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testSegmentRollsWhenTheBatchDoesNotFit() {
        int size = batch("k1", "v1").sizeInBytes();
        HeartbeatSimUnifiedLog log = log(2 * size + 1, Long.MAX_VALUE, NO_LAG, 0);

        assertEquals(0, log.append(batch("k1", "v1")));
        assertEquals(1, log.append(batch("k2", "v2")));
        // 2 * size > segment.bytes - size: the third batch rolls the segment.
        assertEquals(2, log.append(batch("k3", "v3")));
        assertEquals(3, log.append(batch("k4", "v4")));
        assertEquals(4, log.append(batch("k5", "v5")));
        assertEquals(List.of(0L, 2L, 4L), baseOffsets(log));

        // A batch larger than segment.bytes gets a segment of its own.
        String value = "v".repeat(size);
        MemoryRecords large = batch("a", value, "b", value, "c", value, "d", value, "e", value);
        assertTrue(large.sizeInBytes() > 2 * size + 1);
        assertEquals(5, log.append(large));
        assertEquals(10, log.append(batch("k6", "v6")));
        assertEquals(List.of(0L, 2L, 4L, 5L, 10L), baseOffsets(log));
        assertEquals(11, log.logEndOffset());
        assertEquals(List.of("0:k1=v1", "1:k2=v2"), contents(log.segments().get(0)));
        assertEquals(1, log.segments().get(3).batches.size());
    }

    @Test
    public void testSegmentRollsAfterMaxCompactionLag() {
        HeartbeatSimUnifiedLog log = new HeartbeatSimUnifiedLog(new HeartbeatSimUnifiedLog.Config(
            1 << 20, Long.MAX_VALUE, 0.0, NO_LAG, 1000, 0));
        log.append(batchAt(0, "k1", "v1"));
        log.append(batchAt(1000, "k2", "v2"));
        // The batch is more than max.compaction.lag.ms after the first batch of the segment.
        log.append(batchAt(1001, "k3", "v3"));
        assertEquals(List.of(0L, 2L), baseOffsets(log));
    }

    // ---------------------------------------------------------------------------------------------
    // Cleaning.
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testActiveSegmentIsNeverCleaned() {
        int size = batch("k1", "a").sizeInBytes();
        HeartbeatSimUnifiedLog log = log(2 * size + 1, Long.MAX_VALUE, NO_LAG, 0);
        HeartbeatSimLogCleaner cleaner = new HeartbeatSimLogCleaner(log, 100);
        append(log, batch("k1", "a"), batch("k2", "a"), batch("k1", "b"), batch("k2", "b"), batch("k1", "c"));
        assertEquals(List.of(0L, 2L, 4L), baseOffsets(log));
        log.updateHighWatermark(5);

        HeartbeatSimLogCleaner.Cleaning cleaning = clean(cleaner, 0);
        // The dirty section ends at the base offset of the active segment.
        assertEquals(0, cleaning.firstDirtyOffset);
        assertEquals(4, cleaning.firstUncleanableOffset);
        assertEquals(4, cleaning.endOffset);
        assertEquals(4, cleaner.checkpoint());
        // 2:k1=b stays although 4:k1=c is newer: the active segment is not in the offset map.
        assertEquals(List.of("2:k1=b", "3:k2=b", "4:k1=c"), contents(log));
        assertTrue(log.segments().get(0).batches.isEmpty());
    }

    @Test
    public void testCleaningStopsAtTheSegmentHoldingTheHighWatermark() {
        int size = batch("k1", "a").sizeInBytes();
        HeartbeatSimUnifiedLog log = log(2 * size + 1, Long.MAX_VALUE, NO_LAG, 0);
        HeartbeatSimLogCleaner cleaner = new HeartbeatSimLogCleaner(log, 100);
        append(log, batch("k1", "a"), batch("k2", "a"), batch("k1", "b"), batch("k2", "b"), batch("k1", "c"));
        log.updateHighWatermark(3);

        HeartbeatSimLogCleaner.Cleaning cleaning = clean(cleaner, 0);
        // The high watermark is in the segment [2, 4): the dirty section ends at its base offset.
        assertEquals(2, cleaning.firstUncleanableOffset);
        assertEquals(2, cleaning.endOffset);
        assertEquals(List.of("0:k1=a", "1:k2=a", "2:k1=b", "3:k2=b", "4:k1=c"), contents(log));
    }

    @Test
    public void testFullOffsetMapEndsTheCleaningInsideABatchAndTheNextCleaningContinues() {
        MemoryRecords first = batch("k1", "a", "k2", "a", "k3", "a");
        MemoryRecords second = batch("k1", "b");
        HeartbeatSimUnifiedLog log = log(first.sizeInBytes() + second.sizeInBytes(), Long.MAX_VALUE, NO_LAG, 0);
        // Three slots: the offset map holds two keys.
        HeartbeatSimLogCleaner cleaner = new HeartbeatSimLogCleaner(log, 3);
        assertEquals(2, cleaner.offsetMapCapacity());
        append(log, first, second, batch("k4", "a"));
        assertEquals(List.of(0L, 4L), baseOffsets(log));
        log.updateHighWatermark(5);

        // The map is full at 2:k3, so the cleaning ends after 1:k2, inside the first batch. 3:k1=b
        // is past the end, so 0:k1=a stays.
        HeartbeatSimLogCleaner.Cleaning cleaning = clean(cleaner, 0);
        assertTrue(cleaning.offsetMapFull);
        assertEquals(2, cleaning.endOffset);
        assertEquals(2, cleaner.checkpoint());
        assertEquals(List.of("0:k1=a", "1:k2=a", "2:k3=a", "3:k1=b", "4:k4=a"), contents(log));

        // The next cleaning starts at 2 and removes 0:k1=a. The first batch keeps its offsets.
        cleaning = clean(cleaner, 0);
        assertEquals(2, cleaning.firstDirtyOffset);
        assertFalse(cleaning.offsetMapFull);
        assertEquals(4, cleaning.endOffset);
        assertEquals(List.of("1:k2=a", "2:k3=a", "3:k1=b", "4:k4=a"), contents(log));
        RecordBatch batch = log.segments().get(0).batches.get(0).header();
        assertEquals(0, batch.baseOffset());
        assertEquals(2, batch.lastOffset());
    }

    @Test
    public void testFullOffsetMapStopsOnAKeyAlreadyInTheMap() {
        int size = batch("k1", "a").sizeInBytes();
        HeartbeatSimUnifiedLog log = log(3 * size, Long.MAX_VALUE, NO_LAG, 0);
        HeartbeatSimLogCleaner cleaner = new HeartbeatSimLogCleaner(log, 3);
        append(log, batch("k1", "a"), batch("k2", "a"), batch("k1", "b"), batch("k3", "a"));
        log.updateHighWatermark(4);

        // The map holds k1 and k2: 2:k1=b stops the map although k1 is in it.
        HeartbeatSimLogCleaner.Cleaning cleaning = clean(cleaner, 0);
        assertTrue(cleaning.offsetMapFull);
        assertEquals(2, cleaning.endOffset);
        assertEquals(List.of("0:k1=a", "1:k2=a", "2:k1=b", "3:k3=a"), contents(log));
    }

    @Test
    public void testTombstoneIsKeptUntilItsDeleteHorizon() {
        int size = batch("k1", "a").sizeInBytes();
        HeartbeatSimUnifiedLog log = log(2 * size + 1, Long.MAX_VALUE, NO_LAG, 100);
        HeartbeatSimLogCleaner cleaner = new HeartbeatSimLogCleaner(log, 100);
        append(log, batch("k1", "a"), batch("k1", null), batch("k2", "a"), batch("k2", "b"),
            batch("k3", "a"), batch("k3", "b"), batch("k4", "a"));
        assertEquals(List.of(0L, 2L, 4L, 6L), baseOffsets(log));

        // The first cleaning removes 0:k1=a and sets the delete horizon of the tombstone.
        log.updateHighWatermark(2);
        clean(cleaner, 0);
        assertEquals(List.of("1:k1=null", "2:k2=a", "3:k2=b", "4:k3=a", "5:k3=b", "6:k4=a"), contents(log));
        assertEquals(OptionalLong.of(100), log.segments().get(0).batches.get(0).header().deleteHorizonMs());

        // Before the delete horizon, a cleaning keeps the tombstone.
        log.updateHighWatermark(4);
        clean(cleaner, 50);
        assertEquals(List.of("1:k1=null", "3:k2=b", "4:k3=a", "5:k3=b", "6:k4=a"), contents(log));

        // At the delete horizon, the next cleaning removes it.
        log.updateHighWatermark(6);
        clean(cleaner, 100);
        assertEquals(List.of("3:k2=b", "5:k3=b", "6:k4=a"), contents(log));
    }

    @Test
    public void testBatchBeforeTheHighWatermarkIsKeptEmpty() {
        MemoryRecords first = batch("k1", "a");
        MemoryRecords tombstone = batch("k2", null);
        HeartbeatSimUnifiedLog log = log(first.sizeInBytes() + tombstone.sizeInBytes(), Long.MAX_VALUE, NO_LAG, 100);
        // Two slots: the offset map holds one key.
        HeartbeatSimLogCleaner cleaner = new HeartbeatSimLogCleaner(log, 2);
        append(log, first, tombstone, batch("k3", "a"));
        assertEquals(List.of(0L, 2L), baseOffsets(log));
        log.updateHighWatermark(2);

        // The map is full at 1:k2, so the cleaning ends at 1. The segment is rewritten, and the
        // tombstone past the end gets its delete horizon.
        HeartbeatSimLogCleaner.Cleaning cleaning = clean(cleaner, 0);
        assertEquals(1, cleaning.endOffset);
        assertEquals(OptionalLong.of(100), log.segments().get(0).batches.get(1).header().deleteHorizonMs());

        // After the delete horizon, the tombstone is removed. Its batch is the last one before the
        // high watermark, so it is kept empty with its offsets.
        clean(cleaner, 100);
        assertEquals(List.of("0:k1=a", "2:k3=a"), contents(log));
        List<HeartbeatSimUnifiedLog.Batch> batches = log.segments().get(0).batches;
        assertEquals(2, batches.size());
        assertEquals(1, batches.get(1).baseOffset());
        assertEquals(1, batches.get(1).lastOffset());
        assertEquals(0, batches.get(1).header().countOrNull());
    }

    @Test
    public void testMinCompactionLagBoundsTheDirtySection() {
        int size = batchAt(0, "k1", "a").sizeInBytes();
        HeartbeatSimUnifiedLog log = log(2 * size + 1, Long.MAX_VALUE, 1000, 0);
        HeartbeatSimLogCleaner cleaner = new HeartbeatSimLogCleaner(log, 100);
        append(log, batchAt(0, "k1", "a"), batchAt(0, "k2", "a"), batchAt(900, "k1", "b"), batchAt(900, "k2", "b"),
            batchAt(900, "k3", "a"));
        log.updateHighWatermark(5);

        // At 1500, the segment [2, 4) is within min.compaction.lag.ms.
        assertArrayEquals(new long[] {0, 2}, cleaner.cleanableOffsets(1500));
        // At 2000, it is not.
        assertArrayEquals(new long[] {0, 4}, cleaner.cleanableOffsets(2000));
    }

    // ---------------------------------------------------------------------------------------------
    // Reads.
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testReadStopsAtTheEndOfTheSegment() {
        int size = batch("k1", "a").sizeInBytes();
        HeartbeatSimUnifiedLog log = log(2 * size + 1, Long.MAX_VALUE, NO_LAG, 0);
        HeartbeatSimLogCleaner cleaner = new HeartbeatSimLogCleaner(log, 100);
        append(log, batch("k1", "a"), batch("k2", "a"), batch("k3", "a"), batch("k4", "a"),
            batch("k4", "b"), batch("k5", "a"), batch("k6", "a"));
        assertEquals(List.of(0L, 2L, 4L, 6L), baseOffsets(log));

        assertEquals(List.of("0:k1=a", "1:k2=a"), contents(log.read(0, Integer.MAX_VALUE)));
        assertEquals(List.of("1:k2=a"), contents(log.read(1, Integer.MAX_VALUE)));
        assertEquals(List.of("2:k3=a", "3:k4=a"), contents(log.read(2, Integer.MAX_VALUE)));
        // At least one batch, even if it is larger than the max bytes.
        assertEquals(List.of("2:k3=a"), contents(log.read(2, 1)));
        assertEquals(List.of("2:k3=a"), contents(log.read(2, size + 1)));
        assertEquals(List.of("6:k6=a"), contents(log.read(6, Integer.MAX_VALUE)));
        assertEquals(List.of(), contents(log.read(7, Integer.MAX_VALUE)));
        assertThrows(OffsetOutOfRangeException.class, () -> log.read(8, Integer.MAX_VALUE));

        // The cleaning removes 3:k4=a, the last batch of its segment: a read from 3 moves to the
        // next segment.
        log.updateHighWatermark(7);
        clean(cleaner, 0);
        assertEquals(List.of("2:k3=a"), contents(log.read(2, Integer.MAX_VALUE)));
        assertEquals(List.of("4:k4=b", "5:k5=a"), contents(log.read(3, Integer.MAX_VALUE)));
    }

    @Test
    public void testReadReturnsTheWholeBatchHoldingTheOffset() {
        HeartbeatSimUnifiedLog log = log(1 << 20, Long.MAX_VALUE, NO_LAG, 0);
        append(log, batch("k1", "a", "k2", "a", "k3", "a"), batch("k4", "a"));
        assertEquals(List.of("0:k1=a", "1:k2=a", "2:k3=a", "3:k4=a"), contents(log.read(1, Integer.MAX_VALUE)));
    }

    @Test
    public void testReadsInterleavedWithTheSwapsOfACleaning() {
        int size = batch("k1", "a").sizeInBytes();
        HeartbeatSimUnifiedLog log = log(2 * size + 1, Long.MAX_VALUE, NO_LAG, 0);
        HeartbeatSimLogCleaner cleaner = new HeartbeatSimLogCleaner(log, 100);
        append(log, batch("k1", "a"), batch("k2", "a"), batch("k1", "b"), batch("k2", "b"),
            batch("k2", "c"), batch("k4", "a"), batch("k3", "a"));
        assertEquals(List.of(0L, 2L, 4L, 6L), baseOffsets(log));
        log.updateHighWatermark(7);

        HeartbeatSimLogCleaner.Cleaning cleaning = cleaner.startCleaning(0).orElseThrow();
        assertEquals(3, cleaning.groups());
        // The first loader reads the first segment before the cleaning swaps it.
        assertEquals(List.of("0:k1=a", "1:k2=a"), contents(log.read(0, Integer.MAX_VALUE)));

        cleaning.cleanNextGroup();
        // The second loader starts after the first swap: the first segment is empty, so its read
        // moves to the second segment, which still holds 3:k2=b.
        assertEquals(List.of("2:k1=b", "3:k2=b"), contents(log.read(0, Integer.MAX_VALUE)));
        // The first loader goes on and reads the same.
        assertEquals(List.of("2:k1=b", "3:k2=b"), contents(log.read(2, Integer.MAX_VALUE)));

        cleaning.cleanNextGroup();
        // After the second swap, 3:k2=b is gone.
        assertEquals(List.of("2:k1=b"), contents(log.read(0, Integer.MAX_VALUE)));
        assertEquals(List.of("4:k2=c", "5:k4=a"), contents(log.read(4, Integer.MAX_VALUE)));

        cleaning.cleanNextGroup();
        cleaning.done();
        assertEquals(6, cleaner.checkpoint());
        assertEquals(List.of("2:k1=b", "4:k2=c", "5:k4=a", "6:k3=a"), contents(log));
    }

    // ---------------------------------------------------------------------------------------------
    // Truncation.
    // ---------------------------------------------------------------------------------------------

    @Test
    public void testTruncationBelowTheActiveSegmentAbortsTheCleaning() {
        int size = batch("k1", "a").sizeInBytes();
        HeartbeatSimUnifiedLog log = log(2 * size + 1, Long.MAX_VALUE, NO_LAG, 0);
        HeartbeatSimLogCleaner cleaner = new HeartbeatSimLogCleaner(log, 100);
        append(log, batch("k1", "a"), batch("k1", "b"), batch("k1", "c"), batch("k2", "a"), batch("k3", "a"));
        assertEquals(List.of(0L, 2L, 4L), baseOffsets(log));
        log.updateHighWatermark(3);

        HeartbeatSimLogCleaner.Cleaning cleaning = cleaner.startCleaning(0).orElseThrow();
        // The high watermark is in the segment [2, 4): the cleaning covers the first segment only.
        assertEquals(2, cleaning.firstUncleanableOffset);
        assertEquals(1, cleaning.groups());
        assertEquals(List.of(0L), cleaning.nextGroupBaseOffsets());

        // The new leader truncates to the high watermark, below the active segment.
        log.truncateTo(3);
        assertTrue(cleaning.aborted());
        assertFalse(cleaning.hasNextGroup());
        cleaning.done();
        assertEquals(-1, cleaner.checkpoint());
        assertEquals(List.of(0L, 2L), baseOffsets(log));
        assertEquals(3, log.logEndOffset());
        assertEquals(List.of("0:k1=a", "1:k1=b", "2:k1=c"), contents(log));

        // The next cleaning covers the segments below the new active segment.
        clean(cleaner, 0);
        assertEquals(List.of("1:k1=b", "2:k1=c"), contents(log));
        assertEquals(2, cleaner.checkpoint());
        assertThrows(IllegalArgumentException.class, () -> log.truncateTo(2));
    }

    @Test
    public void testTruncationAboveTheActiveSegmentBaseKeepsTheCleaning() {
        int size = batch("k1", "a").sizeInBytes();
        HeartbeatSimUnifiedLog log = log(2 * size + 1, Long.MAX_VALUE, NO_LAG, 0);
        HeartbeatSimLogCleaner cleaner = new HeartbeatSimLogCleaner(log, 100);
        append(log, batch("k1", "a"), batch("k1", "b"), batch("k1", "c"), batch("k2", "a"));
        log.updateHighWatermark(3);

        HeartbeatSimLogCleaner.Cleaning cleaning = cleaner.startCleaning(0).orElseThrow();
        log.truncateTo(3);
        assertFalse(cleaning.aborted());
        cleaning.cleanNextGroup();
        cleaning.done();
        assertEquals(List.of("1:k1=b", "2:k1=c"), contents(log));
    }

    // ---------------------------------------------------------------------------------------------
    // Helpers.
    // ---------------------------------------------------------------------------------------------

    private static HeartbeatSimUnifiedLog log(int segmentBytes, long maxCompactionLagMs, long minCompactionLagMs, long deleteRetentionMs) {
        return new HeartbeatSimUnifiedLog(new HeartbeatSimUnifiedLog.Config(
            segmentBytes, Long.MAX_VALUE, 0.0, minCompactionLagMs, maxCompactionLagMs, deleteRetentionMs));
    }

    /** Runs a whole cleaning at the time. */
    private static HeartbeatSimLogCleaner.Cleaning clean(HeartbeatSimLogCleaner cleaner, long now) {
        HeartbeatSimLogCleaner.Cleaning cleaning = cleaner.startCleaning(now).orElseThrow();
        while (cleaning.hasNextGroup()) cleaning.cleanNextGroup();
        cleaning.done();
        return cleaning;
    }

    private static void append(HeartbeatSimUnifiedLog log, MemoryRecords... batches) {
        for (MemoryRecords batch : batches) log.append(batch);
    }

    /** A batch at time 0 with the keys and values in pairs, a null value for a tombstone. */
    private static MemoryRecords batch(String... keysAndValues) {
        return batchAt(0, keysAndValues);
    }

    private static MemoryRecords batchAt(long timestamp, String... keysAndValues) {
        SimpleRecord[] records = new SimpleRecord[keysAndValues.length / 2];
        for (int i = 0; i < records.length; i++) {
            String value = keysAndValues[2 * i + 1];
            records[i] = new SimpleRecord(timestamp, keysAndValues[2 * i].getBytes(StandardCharsets.UTF_8),
                value == null ? null : value.getBytes(StandardCharsets.UTF_8));
        }
        return MemoryRecords.withRecords(Compression.NONE, records);
    }

    private static List<Long> baseOffsets(HeartbeatSimUnifiedLog log) {
        return log.segments().stream().map(segment -> segment.baseOffset).toList();
    }

    private static List<String> contents(HeartbeatSimUnifiedLog log) {
        List<String> contents = new ArrayList<>();
        log.segments().forEach(segment -> contents.addAll(contents(segment)));
        return contents;
    }

    private static List<String> contents(HeartbeatSimUnifiedLog.Segment segment) {
        return contents(segment.records());
    }

    private static List<String> contents(Records records) {
        List<String> contents = new ArrayList<>();
        for (RecordBatch batch : records.batches()) {
            for (Record record : batch) {
                contents.add(record.offset() + ":" + string(record.key()) + "=" + (record.hasValue() ? string(record.value()) : "null"));
            }
        }
        return contents;
    }

    private static String string(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
