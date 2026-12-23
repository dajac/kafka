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
import org.apache.kafka.common.record.internal.Records;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * A {@link HeartbeatSimLog} that keeps every batch in one segment: no segments, no cleaning, and
 * the log start offset stays at zero.
 */
final class HeartbeatSimListLog implements HeartbeatSimLog {

    private final List<MutableRecordBatch> batches = new ArrayList<>();
    private long logEndOffset;
    private long highWatermark;

    @Override
    public long append(MemoryRecords records) {
        // The log owns a copy of the bytes, as UnifiedLog writes them to its segment.
        ByteBuffer buffer = ByteBuffer.allocate(records.sizeInBytes());
        buffer.put(records.buffer().duplicate());
        buffer.flip();
        long baseOffset = logEndOffset;
        // LogValidator#assignOffsetsNonCompressed: the batches get consecutive offsets.
        for (MutableRecordBatch batch : MemoryRecords.readableRecords(buffer).batches()) {
            long count = batch.lastOffset() - batch.baseOffset() + 1;
            batch.setLastOffset(logEndOffset + count - 1);
            logEndOffset += count;
            batches.add(batch);
        }
        return baseOffset;
    }

    @Override
    public long logStartOffset() {
        return 0;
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
        highWatermark = Math.max(highWatermark, Math.min(offset, logEndOffset));
    }

    @Override
    public void truncateTo(long offset) {
        if (offset < highWatermark) {
            throw new IllegalArgumentException("Truncation to " + offset + " below the high watermark " + highWatermark);
        }
        batches.removeIf(batch -> batch.lastOffset() >= offset);
        logEndOffset = batches.isEmpty() ? 0 : batches.get(batches.size() - 1).nextOffset();
    }

    @Override
    public Records read(long startOffset, int maxBytes) {
        List<MutableRecordBatch> read = new ArrayList<>();
        int size = 0;
        for (MutableRecordBatch batch : batches) {
            if (batch.lastOffset() < startOffset) continue;
            if (!read.isEmpty() && size + batch.sizeInBytes() > maxBytes) break;
            read.add(batch);
            size += batch.sizeInBytes();
        }
        if (read.isEmpty()) return MemoryRecords.EMPTY;
        ByteBuffer buffer = ByteBuffer.allocate(size);
        read.forEach(batch -> batch.writeTo(buffer));
        buffer.flip();
        return MemoryRecords.readableRecords(buffer);
    }
}
