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
import org.apache.kafka.common.record.internal.Records;

/**
 * The __consumer_offsets partition of the coordinator in the heartbeat simulation. The log
 * assigns the offsets.
 */
interface HeartbeatSimLog {
    /**
     * Appends the batch, assigning offsets from the log end offset.
     *
     * @return The base offset of the batch.
     */
    long append(MemoryRecords records);

    long logStartOffset();

    long logEndOffset();

    long highWatermark();

    /**
     * Moves the high watermark forward, never past the log end offset.
     */
    void updateHighWatermark(long offset);

    /**
     * Removes every batch at or above the offset; the offset is at least the high watermark.
     */
    void truncateTo(long offset);

    /**
     * Whole batches from the segment holding {@code startOffset}, at least one batch even if it
     * is larger than {@code maxBytes}, as {@code UnifiedLog#read} does.
     */
    Records read(long startOffset, int maxBytes);
}
