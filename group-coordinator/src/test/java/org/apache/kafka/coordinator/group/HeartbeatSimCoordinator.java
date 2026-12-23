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

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.errors.CoordinatorLoadInProgressException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.errors.NotCoordinatorException;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnsupportedAssignorException;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatResponseData;
import org.apache.kafka.common.message.DeleteGroupsResponseData;
import org.apache.kafka.common.message.HeartbeatRequestData;
import org.apache.kafka.common.message.HeartbeatResponseData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.apache.kafka.common.message.LeaveGroupRequestData;
import org.apache.kafka.common.message.LeaveGroupResponseData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.OffsetFetchResponseData;
import org.apache.kafka.common.message.SyncGroupRequestData;
import org.apache.kafka.common.message.SyncGroupResponseData;
import org.apache.kafka.common.network.ClientInformation;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.AbstractRecords;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.ControlRecordType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.record.internal.MutableRecordBatch;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.requests.ApiError;
import org.apache.kafka.common.requests.OffsetCommitRequest;
import org.apache.kafka.common.requests.OffsetCommitResponse;
import org.apache.kafka.common.requests.OffsetFetchRequest;
import org.apache.kafka.common.requests.OffsetFetchResponse;
import org.apache.kafka.common.requests.RequestContext;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.TransactionResult;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorExecutorImpl;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.CoordinatorShardScheduler;
import org.apache.kafka.coordinator.common.runtime.CoordinatorTimer;
import org.apache.kafka.coordinator.common.runtime.CoordinatorTimerImpl;
import org.apache.kafka.coordinator.common.runtime.Deserializer;
import org.apache.kafka.coordinator.group.api.assignor.ConsumerGroupPartitionAssignor;
import org.apache.kafka.coordinator.group.api.assignor.SubscriptionType;
import org.apache.kafka.coordinator.group.classic.ClassicGroup;
import org.apache.kafka.coordinator.group.classic.ClassicGroupState;
import org.apache.kafka.coordinator.group.generated.GroupMetadataKey;
import org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetrics;
import org.apache.kafka.coordinator.group.metrics.GroupCoordinatorMetricsShard;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroup;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroupMember;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupConfig;
import org.apache.kafka.server.util.timer.Timer;
import org.apache.kafka.server.util.timer.TimerTask;
import org.apache.kafka.server.util.timer.TimerTaskEntry;
import org.apache.kafka.timeline.SnapshotRegistry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.apache.kafka.common.requests.ConsumerGroupHeartbeatRequest.LEAVE_GROUP_MEMBER_EPOCH;
import static org.apache.kafka.common.requests.ConsumerGroupHeartbeatRequest.LEAVE_GROUP_STATIC_MEMBER_EPOCH;
import static org.apache.kafka.coordinator.common.runtime.CoordinatorOperationExceptionHelper.handleOperationException;

/**
 * The group coordinator of the heartbeat simulation: a real {@link GroupCoordinatorShard} (with
 * the real {@link CoordinatorTimerImpl}) driven by a model of the coordinator runtime on each
 * broker, of the {@code __consumer_offsets} partition and its replication, and of the request
 * handling of {@code KafkaApis} and {@link GroupCoordinatorService}.
 * <p>
 * The partition:
 * <ul>
 *   <li>Its log is a {@link HeartbeatSimLog} of real record batches (magic v2, no compression),
 *       whose keys and values are serialized by {@link GroupCoordinatorRecordSerde}.</li>
 *   <li>The appends follow {@code CoordinatorPartitionWriter#append} with {@code acks=1}: the
 *       leader writes locally and the followers replicate in offset order, so the high watermark
 *       moves to the end of the log as of a fetch, a few milliseconds later. While a follower
 *       lags ({@link #lagReplication}), the high watermark stalls and every batch written in the
 *       meantime waits. An append fails with {@code NotLeaderOrFollowerException} once the
 *       broker knows it does not lead, {@code KafkaStorageException} once its log directory
 *       failed, and {@code RecordTooLargeException} for a batch above {@code max.message.bytes}
 *       ({@code UnifiedLog#analyzeAndValidateRecords}).</li>
 *   <li>A leader change takes effect on each broker when it learns it, as KRaft brokers do: the
 *       new leader keeps the log up to a batch end between the high watermark and the log end,
 *       and loads it. The previous leader keeps serving from its state until it learns it lost
 *       the partition (the deposed window): its writes extend its own copy of the log, never
 *       commit, and fail when it unloads.</li>
 *   <li>The brokers learn a new metadata image at once. The runtime of each broker keeps the
 *       latest image for its next load ({@code CoordinatorRuntime#onMetadataUpdate}) and applies
 *       it to its coordinator in an event of its own, if the coordinator is active then. When
 *       topics are deleted, each broker with a coordinator of the partition schedules a write
 *       operation that deletes their offsets ({@code GroupCoordinatorService#onMetadataUpdate});
 *       it fails if that coordinator is not active.</li>
 * </ul>
 * The runtime of a broker follows {@code CoordinatorRuntime}:
 * <ul>
 *   <li>One event queue per broker for the partition. Events run one at a time; a request's
 *       operation runs when the queue reaches it, high watermark updates and linger flushes go
 *       to the front, timeouts, flushes of the adaptive linger and loads to the back. The thread
 *       can stall ({@link #stall}), so that events queue up behind it.</li>
 *   <li>Write operations accumulate in the current batch ({@code CoordinatorContext#append}):
 *       their records are replayed, then appended to a {@link MemoryRecordsBuilder} limited to
 *       {@code max.message.bytes}. Atomic writes start a new batch when they do not fit. The
 *       batch is flushed when the linger expires ({@code group.coordinator.append.linger.ms}), by
 *       a flush event queued behind the pending events (the adaptive linger, -1), or when it is
 *       full. A failed flush reverts the state to the base of the batch and fails every
 *       operation of the batch ({@code failCurrentBatch}).</li>
 *   <li>An operation completes when the high watermark passes the end of its batch; one without
 *       records waits for the pending writes. An operation not completed within the write
 *       timeout fails with a timeout, but its records stay in the log.</li>
 *   <li>The load follows {@code CoordinatorLoaderImpl#doLoad}: it reads the log from the log
 *       start offset in fetches of {@code offsets.load.buffer.size}, deserializes the records
 *       and replays them, then the runtime activates the coordinator and registers its high
 *       watermark listener. An unload cancels the timers and the tasks of the executor, and
 *       fails the pending operations and the current batch with NOT_COORDINATOR. The
 *       {@link Loader} reads one fetch at a time: the hooks see each fetch, so that the log
 *       cleaner can swap segments in between, and the loads that check the log replay it into
 *       a coordinator that no broker runs ({@link #newReplica}).</li>
 *   <li>The executor of a coordinator is the real {@link CoordinatorExecutorImpl}: a task runs on
 *       the simulation clock after a delay, as on a thread of its own, and its result is applied
 *       by a write operation on the broker of the coordinator that scheduled it.</li>
 * </ul>
 * The snapshot handling is the one of {@code SnapshottableCoordinator}. The requests are
 * validated against the metadata of the brokers as {@code KafkaApis} validates them.
 */
public class HeartbeatSimCoordinator {

    private static final Logger LOG = LoggerFactory.getLogger(HeartbeatSimCoordinator.class);

    public static final TopicPartition COORDINATOR_PARTITION = new TopicPartition("__consumer_offsets", 0);

    /** The default max.message.bytes of the broker, which __consumer_offsets inherits. */
    public static final int DEFAULT_MAX_MESSAGE_BYTES = 1024 * 1024 + 12;

    /** CoordinatorRuntime#INITIAL_BUFFER_SIZE. */
    private static final int INITIAL_BUFFER_SIZE = 512 * 1024;

    /** CoordinatorLoaderImpl#DEFAULT_COMMIT_INTERVAL_OFFSETS. */
    private static final long LOAD_COMMIT_INTERVAL_OFFSETS = 16384;

    private static final GroupCoordinatorRecordSerde SERDE = new GroupCoordinatorRecordSerde();

    /**
     * Hooks into the simulation.
     */
    public interface Hooks {
        /** Runs the action on the simulation clock. */
        void schedule(long delayMs, String description, Runnable action);

        /**
         * The time for the followers to replicate a batch with the operations of these labels while
         * none of them lags; empty for the catch-up of a new leader.
         */
        long replicationDelayMs(List<String> operations);

        /** The time until a task of the coordinator executor runs. */
        long executorDelayMs();

        /** The request being handled, to restore when its operation runs. Null for none. */
        Object currentRequest();

        /** Restores the request of an operation, or none if null. */
        void restoreRequest(Object request);

        /** The label of the current request, for the traces and the fault rules; empty for none. */
        String requestLabel();

        /** Whether the append of a batch with the operations of these labels fails. */
        boolean failAppend(List<String> operations);

        /** A batch failed: its operations fail with the error. */
        void onBatchFailed(List<String> operations, boolean conversion, Throwable error);

        /** An error that the real coordinator would log as unexpected. */
        void onInternalError(String description, Throwable error);

        /** The offsets of the deleted topics were not deleted. */
        void onTopicsDeletedFailed(List<GroupCoordinatorShard.DeletedTopic> deletedTopics, Throwable error);

        /** A write operation's records were appended to the log. */
        void onWriteApplied(String description);

        /**
         * A timer operation of the shard generated records although the timer that the shard
         * scheduled last under its key had not expired yet, or had been cancelled: a task that
         * CoordinatorTimerImpl scheduled on its own, the retry of a failed write, replaced it.
         *
         * @param scheduledAtMs When the shard scheduled the timer last.
         * @param expiresAtMs   When that timer expires, -1 if the shard cancelled it.
         * @param failedAtMs    When the last write of the timer failed, -1 for none.
         * @param failure       The error of that write, null for none.
         */
        default void onStaleTimerFired(String key, long scheduledAtMs, long expiresAtMs, long failedAtMs, String failure) { }

        /** A heartbeat was applied: the member before and after it, null if absent. */
        void onHeartbeatApplied(ConsumerGroupHeartbeatRequestData request, ConsumerGroupMember before, ConsumerGroupMember after);

        /**
         * A heartbeat of a member that kept its server assignor bumped the group epoch while the
         * coordinator computed, for the unchanged member, another preferred assignor than the one
         * of the group.
         */
        void onPreferredAssignorFlip(ConsumerGroupHeartbeatRequestData request, String groupAssignor, String computedAssignor,
                                     int groupEpochBefore, int groupEpochAfter);

        /**
         * A heartbeat computed the target assignment with the subscription type of the group
         * before the heartbeat, which differs from the one of the group after it.
         */
        void onStaleSubscriptionType(String memberId, String request, SubscriptionType used, SubscriptionType after,
                                     int assignmentEpoch);

        /** The coordinator validated an offset commit; the group is the state it was validated against. */
        void onOffsetCommit(OffsetCommitRequestData request, OffsetCommitResponseData response, Optional<ConsumerGroup> group);

        /** The state that a leader loaded differs from the state of the previous leader at the same offset. */
        void onLoadMismatch(String detail);

        /**
         * The state that a leader loaded differs from the state of the previous leader at the same
         * offset only in the groups that the previous leader had out of sync with its log by a
         * known issue, by group id: the issue.
         */
        default void onLoadMismatchExplained(Map<String, String> outOfSync, String detail) { }

        /** A leader activated with a committed offset below the high watermark of its log. */
        void onMissedHighWatermark(String detail);

        /** A coordinator appended to the log after its broker lost the leadership and got it back. */
        void onStaleAppend(String detail);

        /**
         * A write operation timed out; its records stay in the log, where they get committed
         * later if the coordinator owns the log. The state is the one of the coordinator of the
         * operation.
         */
        void onWriteTimeout(String operation, boolean inLog);

        /** Something happened in the runtime or the partition. */
        void trace(String line);

        /** A load of the log by a coordinator starts. */
        default void onLoadStarted(Loader loader) { }

        /** A load fetched from the log and fetches again: the cleaner may swap segments in between. */
        default void onLoadFetch(Loader loader) { }

        /** The replay of a record of a load failed: the load fails. */
        default void onLoadReplayError(Loader loader, long offset, Throwable error) { }

        /** A load read the log to its end, or failed. */
        default void onLoadCompleted(Loader loader, boolean failed) { }

        /** A batch failed: the runtime reverts the timeline, but not the classic groups of these records. */
        default void onAppendFailed(List<CoordinatorRecord> records) { }

        /**
         * A batch failed and the revert kept a conversion of a group: the batch started in the
         * append of the operation that converted the group, after the runtime flushed the previous
         * batch, so the snapshot at its base offset already has the conversion. The group types
         * are the ones before the operation and after the revert.
         */
        default void onFailedWriteKeptConversion(String operation, Map<String, String> typesBefore, Map<String, String> typesAfter,
                                                 Throwable error) { }

        /** An operation removed a group from the state without writing its tombstones. */
        default void onGroupRemovedWithoutRecords(String groupId, String operation) { }
    }

    enum Status {
        ACTIVE, LOADING, NONE
    }

    /** CoordinatorRuntime.CoordinatorState, without INITIAL. */
    enum ContextState {
        LOADING, ACTIVE, FAILED, CLOSED
    }

    /** An event of the event processor of a broker. */
    private record Event(String name, Runnable action) { }

    /** A DeferredEvent: an operation waiting for its records to be committed. */
    private static final class Deferred {
        private final Consumer<Throwable> completion;
        private boolean done;

        Deferred(Consumer<Throwable> completion) {
            this.completion = completion;
        }

        void complete(Throwable error) {
            if (done) return;
            done = true;
            completion.accept(error);
        }
    }

    /** An operation whose records are in the current batch. */
    private record BatchOp(String label, Object request, boolean conversion) { }

    /** CoordinatorRuntime.CoordinatorBatch. */
    private static final class Batch {
        final long baseOffset;
        final long appendTimeMs;
        final MemoryRecordsBuilder builder;
        final int epoch;
        final List<Deferred> deferredEvents = new ArrayList<>();
        final List<BatchOp> ops = new ArrayList<>();
        final List<CoordinatorRecord> records = new ArrayList<>();
        long nextOffset;
        boolean lingerCancelled;
        // The operation whose append flushed the previous batch and started this one, and the
        // group types before the operation ran: the snapshot at the base offset was created after
        // the operation updated the state.
        String startedByAppendOf;
        Map<String, String> groupTypesBeforeStartingOperation;

        Batch(long baseOffset, long appendTimeMs, MemoryRecordsBuilder builder, int epoch) {
            this.baseOffset = baseOffset;
            this.nextOffset = baseOffset;
            this.appendTimeMs = appendTimeMs;
            this.builder = builder;
            this.epoch = epoch;
        }
    }

    /**
     * The state of the previous leader when it stopped writing to the log of the partition, with
     * the classic groups that it describes: the stable ones, whose state the log has.
     */
    private record LastState(long offset, boolean pendingBatch, String state, Set<String> classicGroups, Map<String, String> outOfSync,
                             String stateInSync) { }

    /**
     * A broker: its view of the partition (ReplicaManager) and its coordinator runtime for it.
     */
    private final class Broker {
        final int node;
        final ArrayDeque<Event> queue = new ArrayDeque<>();
        boolean processing;
        boolean resumeScheduled;
        long busyUntilMs;
        // The broker leads the partition as far as it knows, since the election of this number.
        boolean leader;
        int leadership;
        boolean logDirFailed;
        // Once another broker took the log over: the end and the high watermark of this broker's copy.
        long ownLogEndOffset;
        long ownHighWatermark;
        Context context;

        Broker(int node) {
            this.node = node;
        }

        void enqueueLast(String name, Runnable action) {
            queue.addLast(new Event(name, action));
            process();
        }

        void enqueueFirst(String name, Runnable action) {
            queue.addFirst(new Event(name, action));
            process();
        }

        /**
         * Runs the queued events in order, unless the thread is stalled. An event queued while
         * one runs waits for its turn.
         */
        void process() {
            if (processing) return;
            processing = true;
            try {
                while (!queue.isEmpty()) {
                    long now = time.milliseconds();
                    if (now < busyUntilMs) {
                        if (!resumeScheduled) {
                            resumeScheduled = true;
                            hooks.schedule(busyUntilMs - now, "coordinator thread of node " + node + " resumes", () -> {
                                resumeScheduled = false;
                                process();
                            });
                        }
                        return;
                    }
                    Event event = queue.pollFirst();
                    try {
                        event.action().run();
                    } catch (Throwable t) {
                        hooks.onInternalError("event " + event.name() + " on node " + node, t);
                    }
                }
            } finally {
                processing = false;
            }
        }

        long highWatermark() {
            return logOwner == node ? log.highWatermark() : ownHighWatermark;
        }
    }

    /**
     * The coordinator of the partition loaded by one broker (CoordinatorContext and
     * SnapshottableCoordinator).
     */
    final class Context implements CoordinatorShardScheduler<CoordinatorRecord> {
        final Broker broker;
        final int generation;
        // The hand-over of the log that this coordinator loads.
        final int loadedOwnership;
        final SnapshotRegistry snapshotRegistry;
        final GroupMetadataManager groupMetadataManager;
        final OffsetMetadataManager offsetMetadataManager;
        final GroupCoordinatorShard shard;
        final CoordinatorTimerImpl<CoordinatorRecord> timer;
        // The timer that the shard uses: it records the schedules of the shard, but not those
        // that CoordinatorTimerImpl makes on its own to retry a failed write.
        final RecordingTimer shardTimer;
        // By key, when the shard last scheduled the timer and when it expires (-1 once cancelled).
        final Map<String, long[]> timerSchedules = new HashMap<>();
        // By key, when the last write of the timer failed, and its error.
        final Map<String, Long> timerWriteFailures = new HashMap<>();
        final Map<String, String> timerWriteFailureErrors = new HashMap<>();
        final CoordinatorExecutorImpl<CoordinatorRecord> executor;
        final TreeMap<Long, List<Deferred>> deferredQueue = new TreeMap<>();
        ContextState state = ContextState.LOADING;
        long lastWrittenOffset;
        long lastCommittedOffset;
        Batch currentBatch;
        int batchEpoch;
        // The high watermark listener: registered at activation, inactive once the broker stops leading.
        boolean listenerActive;
        long pendingHighWatermark = -1;
        // The groups whose state differs from the log by a known issue, by group id: the issue.
        final Map<String, String> outOfSync = new TreeMap<>();

        Context(Broker broker, int generation) {
            this.broker = broker;
            this.generation = generation;
            this.loadedOwnership = ownership;
            LogContext logContext = new LogContext("[Coordinator " + generation + " on node " + broker.node + "] ");
            this.snapshotRegistry = new SnapshotRegistry(logContext);
            this.timer = new CoordinatorTimerImpl<>(logContext, new SimTimer(this), this);
            this.shardTimer = new RecordingTimer(this);
            this.executor = new CoordinatorExecutorImpl<>(logContext, new SimExecutorService(broker), this);
            // GroupCoordinatorShard.Builder#build, keeping the group metadata manager.
            GroupCoordinatorMetricsShard metricsShard = metrics.newMetricsShard(snapshotRegistry, COORDINATOR_PARTITION);
            this.groupMetadataManager = new GroupMetadataManager.Builder()
                .withLogContext(logContext)
                .withSnapshotRegistry(snapshotRegistry)
                .withTime(time)
                .withTimer(shardTimer)
                .withExecutor(executor)
                .withConfig(config)
                .withGroupConfigManager(groupConfigManager)
                .withGroupCoordinatorMetricsShard(metricsShard)
                .withShareGroupAssignor(config.shareGroupAssignors().get(0))
                .withStreamsGroupAssignors(config.streamsGroupAssignors())
                .withStreamsGroupAssignmentRefiner(config.streamsGroupAssignmentRefiner())
                .withAuthorizerPlugin(Optional.empty())
                .build();
            this.offsetMetadataManager = new OffsetMetadataManager.Builder()
                .withLogContext(logContext)
                .withSnapshotRegistry(snapshotRegistry)
                .withTime(time)
                .withGroupMetadataManager(groupMetadataManager)
                .withGroupCoordinatorConfig(config)
                .withGroupCoordinatorMetricsShard(metricsShard)
                .build();
            this.shard = new GroupCoordinatorShard(
                logContext,
                groupMetadataManager,
                offsetMetadataManager,
                time,
                shardTimer,
                config,
                metrics,
                metricsShard
            );
            snapshotRegistry.idempotentCreateSnapshot(0);
        }

        boolean active() {
            return broker.context == this && state == ContextState.ACTIVE;
        }

        // SnapshottableCoordinator

        void updateLastWrittenOffset(long offset) {
            if (offset <= lastWrittenOffset) {
                throw new IllegalStateException("New last written offset " + offset + " must be greater than " + lastWrittenOffset);
            }
            lastWrittenOffset = offset;
            snapshotRegistry.idempotentCreateSnapshot(offset);
        }

        void revertLastWrittenOffset(long offset) {
            if (offset > lastWrittenOffset) {
                throw new IllegalStateException("New offset " + offset + " must be less than or equal to " + lastWrittenOffset);
            }
            lastWrittenOffset = offset;
            snapshotRegistry.revertToSnapshot(offset);
        }

        void updateLastCommittedOffset(long offset) {
            if (offset < lastCommittedOffset) {
                throw new IllegalStateException("New committed offset " + offset + " must be greater than or equal to " + lastCommittedOffset);
            }
            if (offset > lastWrittenOffset) {
                throw new IllegalStateException("New committed offset " + offset + " must be less than or equal to " + lastWrittenOffset);
            }
            lastCommittedOffset = offset;
            snapshotRegistry.deleteSnapshotsUpTo(offset);
        }

        // DeferredEventQueue

        void defer(long offset, Deferred event) {
            deferredQueue.computeIfAbsent(offset, __ -> new ArrayList<>()).add(event);
        }

        void deferAll(long offset, List<Deferred> events) {
            events.forEach(event -> defer(offset, event));
        }

        void completeUpTo(long offset) {
            // The completions may start new writes, so they run after the events are removed.
            List<Deferred> completed = new ArrayList<>();
            Iterator<Map.Entry<Long, List<Deferred>>> it = deferredQueue.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Long, List<Deferred>> entry = it.next();
                if (entry.getKey() > offset) break;
                it.remove();
                completed.addAll(entry.getValue());
            }
            completed.forEach(event -> event.complete(null));
        }

        void failAll(Throwable error) {
            List<Deferred> pending = new ArrayList<>();
            deferredQueue.values().forEach(pending::addAll);
            deferredQueue.clear();
            pending.forEach(event -> event.complete(error));
        }

        // CoordinatorContext

        /** CoordinatorContext#waitForPendingWrites. */
        void waitForPendingWrites(Deferred event) {
            if (currentBatch != null && currentBatch.builder.numRecords() > 0) {
                currentBatch.deferredEvents.add(event);
            } else if (lastCommittedOffset < lastWrittenOffset) {
                defer(lastWrittenOffset, event);
            } else {
                event.complete(null);
            }
        }

        /** CoordinatorContext#append, for writes without producer id. */
        void append(
            String label,
            Object request,
            CoordinatorResult<?, CoordinatorRecord> result,
            Deferred event,
            Map<String, String> groupTypesBefore,
            Consumer<Context> afterReplay
        ) {
            if (state != ContextState.ACTIVE) {
                throw new IllegalStateException("Coordinator must be active to append records");
            }
            List<CoordinatorRecord> records = result.records();
            if (records.isEmpty()) {
                waitForPendingWrites(event);
                return;
            }
            long currentTimeMs = time.milliseconds();
            maybeAllocateNewBatch(currentTimeMs);

            List<SimpleRecord> recordsToAppend = new ArrayList<>(records.size());
            for (CoordinatorRecord record : records) {
                recordsToAppend.add(new SimpleRecord(currentTimeMs, SERDE.serializeKey(record), SERDE.serializeValue(record)));
            }

            boolean isAtomic = result.isAtomic();
            if (isAtomic) {
                int estimatedSizeUpperBound = AbstractRecords.estimateSizeInBytes(
                    currentBatch.builder.magic(),
                    CompressionType.NONE,
                    recordsToAppend
                );
                if (currentBatch.builder.numRecords() > 0 && !currentBatch.builder.hasRoomFor(estimatedSizeUpperBound)) {
                    // A large atomic write goes into a batch by itself.
                    flushCurrentBatch();
                    maybeAllocateNewBatch(currentTimeMs);
                    currentBatch.startedByAppendOf = label;
                    currentBatch.groupTypesBeforeStartingOperation = groupTypesBefore;
                }
            }

            for (int i = 0; i < records.size(); i++) {
                SimpleRecord recordToAppend = recordsToAppend.get(i);
                if (!isAtomic) {
                    boolean hasRoomFor = currentBatch.builder.hasRoomFor(
                        recordToAppend.timestamp(),
                        recordToAppend.key(),
                        recordToAppend.value(),
                        recordToAppend.headers()
                    );
                    if (!hasRoomFor) {
                        flushCurrentBatch();
                        maybeAllocateNewBatch(currentTimeMs);
                        currentBatch.startedByAppendOf = label;
                        currentBatch.groupTypesBeforeStartingOperation = groupTypesBefore;
                    }
                }
                try {
                    if (result.replayRecords()) {
                        shard.replay(currentBatch.nextOffset, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH, records.get(i));
                    }
                    currentBatch.builder.append(recordToAppend);
                    currentBatch.records.add(records.get(i));
                    currentBatch.nextOffset++;
                } catch (Throwable t) {
                    hooks.onInternalError("replay of " + label, t);
                    currentBatch.deferredEvents.add(event);
                    failCurrentBatch(t);
                    return;
                }
            }

            currentBatch.deferredEvents.add(event);
            boolean conversion = !groupTypesBefore.isEmpty() && conversion(groupTypesBefore, groupTypes(this));
            currentBatch.ops.add(new BatchOp(label, request, conversion));
            // The invariants check the latest state, so the simulation sees the operation as soon
            // as its records are replayed.
            afterReplay.accept(this);
            maybeFlushCurrentBatch(currentTimeMs);
        }

        /** CoordinatorContext#maybeAllocateNewBatch. */
        void maybeAllocateNewBatch(long currentTimeMs) {
            if (currentBatch != null) return;
            MemoryRecordsBuilder builder = new MemoryRecordsBuilder(
                ByteBuffer.allocate(Math.min(INITIAL_BUFFER_SIZE, maxMessageBytes())),
                RecordBatch.CURRENT_MAGIC_VALUE,
                Compression.NONE,
                TimestampType.CREATE_TIME,
                0L,
                currentTimeMs,
                RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH,
                0,
                false,
                false,
                RecordBatch.NO_PARTITION_LEADER_EPOCH,
                maxMessageBytes()
            );
            batchEpoch++;
            Batch batch = new Batch(lastWrittenOffset, currentTimeMs, builder, batchEpoch);
            currentBatch = batch;
            OptionalInt lingerMs = config.appendLingerMs();
            if (lingerMs.isPresent()) {
                if (lingerMs.getAsInt() > 0) {
                    // The linger timer pushes a flush to the front of the queue.
                    hooks.schedule(lingerMs.getAsInt(), "linger of a batch on node " + broker.node, () -> {
                        if (batch.lingerCancelled) return;
                        broker.enqueueFirst("FlushBatch", () -> {
                            if (batch.lingerCancelled || !active()) return;
                            flushQuietly();
                        });
                    });
                }
            } else {
                // The adaptive linger: a flush at the end of the queue, behind the pending events.
                int expectedBatchEpoch = batchEpoch;
                broker.enqueueLast("FlushBatch", () -> {
                    if (active() && currentBatch != null && batchEpoch == expectedBatchEpoch) flushQuietly();
                });
            }
        }

        private void flushQuietly() {
            try {
                flushCurrentBatch();
            } catch (Throwable t) {
                // failCurrentBatch already failed the operations of the batch.
            }
        }

        /** CoordinatorContext#maybeFlushCurrentBatch. */
        void maybeFlushCurrentBatch(long currentTimeMs) {
            if (currentBatch == null) return;
            OptionalInt lingerMs = config.appendLingerMs();
            if ((lingerMs.isPresent() && currentTimeMs - currentBatch.appendTimeMs >= lingerMs.getAsInt()) ||
                !currentBatch.builder.hasRoomFor(0)) {
                flushCurrentBatch();
            }
        }

        /** CoordinatorContext#flushCurrentBatch. */
        void flushCurrentBatch() {
            if (currentBatch == null) return;
            Batch batch = currentBatch;
            try {
                if (batch.builder.numRecords() == 0) {
                    failCurrentBatch(new IllegalStateException("Record batch was empty"));
                    return;
                }
                MemoryRecords records = batch.builder.build();
                if (hooks.failAppend(labels(batch))) {
                    throw new NotEnoughReplicasException("Append failed");
                }
                boolean conversion = batch.ops.stream().anyMatch(BatchOp::conversion);
                if (conversion) {
                    maxConversionBatchBytes = Math.max(maxConversionBatchBytes, records.sizeInBytes());
                } else {
                    maxBatchBytes = Math.max(maxBatchBytes, records.sizeInBytes());
                }
                if (logOwner == broker.node && loadedOwnership != ownership && broker.leader) {
                    hooks.onStaleAppend("coordinator " + generation + " on node " + broker.node + " appends " + labels(batch) +
                        " to the log that node " + broker.node + " leads again since; the coordinator loaded the log before");
                }
                long offset = appendToLog(broker, records, conversion, labels(batch));
                // The writes of a deposed leader extend its own copy of the log, which no one reads.
                boolean inLog = logOwner == broker.node;
                updateLastWrittenOffset(offset);
                if (offset != batch.nextOffset) {
                    // The state machine is out of sync with the log: the runtime fails the
                    // coordinator, which fails the pending operations, and loads it again.
                    hooks.trace("coordinator " + generation + " on node " + broker.node + " is out of sync with the log: offset " +
                        offset + " while it expected " + batch.nextOffset + "; it loads the log again");
                    state = ContextState.FAILED;
                    unload();
                    broker.context = null;
                    startLoad(broker, 0, null);
                    throw Errors.NOT_COORDINATOR.exception();
                }
                deferAll(offset, batch.deferredEvents);
                freeCurrentBatch();
                for (BatchOp op : inLog ? batch.ops : List.<BatchOp>of()) {
                    Object previous = hooks.currentRequest();
                    hooks.restoreRequest(op.request());
                    try {
                        hooks.onWriteApplied(op.label());
                    } finally {
                        hooks.restoreRequest(previous);
                    }
                }
            } catch (Throwable t) {
                if (currentBatch == batch) failCurrentBatch(t);
                throw t;
            }
        }

        /** CoordinatorContext#failCurrentBatch. */
        void failCurrentBatch(Throwable t) {
            if (currentBatch == null) return;
            Batch batch = currentBatch;
            revertLastWrittenOffset(batch.baseOffset);
            freeCurrentBatch();
            // The records of a deposed leader are not in the log.
            if (logOwner == broker.node) hooks.onAppendFailed(batch.records);
            if (logOwner == broker.node && batch.startedByAppendOf != null && !batch.groupTypesBeforeStartingOperation.isEmpty()) {
                Map<String, String> typesAfter = groupTypes(this);
                if (conversion(batch.groupTypesBeforeStartingOperation, typesAfter)) {
                    batch.groupTypesBeforeStartingOperation.forEach((groupId, type) -> {
                        if (typesAfter.containsKey(groupId) && !typesAfter.get(groupId).equals(type)) {
                            outOfSync.put(groupId, "failed-write-keeps-conversion");
                        }
                    });
                    hooks.onFailedWriteKeptConversion(batch.startedByAppendOf, batch.groupTypesBeforeStartingOperation, typesAfter, t);
                }
            }
            hooks.onBatchFailed(labels(batch), batch.ops.stream().anyMatch(BatchOp::conversion), t);
            batch.deferredEvents.forEach(event -> event.complete(t));
        }

        void freeCurrentBatch() {
            currentBatch.lingerCancelled = true;
            currentBatch = null;
        }

        /** CoordinatorContext#unload. */
        void unload() {
            listenerActive = false;
            timer.cancelAll();
            executor.cancelAll();
            failAll(Errors.NOT_COORDINATOR.exception());
            failCurrentBatch(Errors.NOT_COORDINATOR.exception());
            try {
                shard.onUnloaded();
            } catch (Throwable t) {
                hooks.onInternalError("unload of coordinator " + generation, t);
            }
        }

        @Override
        public CompletableFuture<Void> scheduleWriteOperation(String operationName, WriteOperation<CoordinatorRecord> operation) {
            CompletableFuture<Void> future = new CompletableFuture<>();
            String key = operationName.startsWith("Timeout(key=") ? operationName.substring("Timeout(key=".length(), operationName.length() - 1) : null;
            // The operation cancels the timers of the member that it fences: the schedule of the key
            // before the operation, and the record that the operation changed.
            long[][] schedules = new long[2][];
            broker.enqueueLast(operationName, () -> runWrite(broker, this, operationName, null, ctx -> {
                schedules[0] = key == null ? null : timerSchedules.get(key);
                schedules[1] = schedules[0] == null ? null : schedules[0].clone();
                CoordinatorResult<Void, CoordinatorRecord> result = operation.generate();
                if (schedules[1] != null && !result.records().isEmpty()) checkTimerFire(key, schedules[1]);
                return result;
            }, ctx -> { }, (response, error) -> {
                if (error != null) {
                    Throwable cause = Errors.maybeUnwrapException(error);
                    if (key != null && !(cause instanceof RejectedExecutionException) && !(cause instanceof NotCoordinatorException) &&
                        !(cause instanceof CoordinatorLoadInProgressException)) {
                        // CoordinatorTimerImpl schedules the task again under the same key: the
                        // retry of the expiry, unless the shard scheduled the key since.
                        timerWriteFailures.put(key, time.milliseconds());
                        timerWriteFailureErrors.put(key, cause.getClass().getSimpleName());
                        if (schedules[0] != null && timerSchedules.get(key) == schedules[0]) {
                            System.arraycopy(schedules[1], 0, schedules[0], 0, schedules[0].length);
                        }
                    }
                    future.completeExceptionally(error);
                } else {
                    future.complete(null);
                }
            }));
            return future;
        }

        /**
         * The timer operation of the key runs: CoordinatorTimerImpl runs only the task that holds
         * the key. If the timer that the shard scheduled last has not expired, or was cancelled,
         * the task is one that the timer scheduled on its own.
         */
        private void checkTimerFire(String key, long[] schedule) {
            if (schedule[1] >= 0 && time.milliseconds() >= schedule[1]) return;
            hooks.onStaleTimerFired(key, schedule[0], schedule[1], timerWriteFailures.getOrDefault(key, -1L),
                timerWriteFailureErrors.get(key));
        }
    }

    /**
     * The timer of the shard: CoordinatorTimerImpl, recording what the shard schedules and cancels.
     */
    private final class RecordingTimer implements CoordinatorTimer<CoordinatorRecord> {
        private final Context context;

        RecordingTimer(Context context) {
            this.context = context;
        }

        private void record(String key, long delay, TimeUnit unit) {
            long nowMs = time.milliseconds();
            context.timerSchedules.put(key, new long[] {nowMs, nowMs + unit.toMillis(delay)});
        }

        @Override
        public void schedule(String key, long delay, TimeUnit unit, boolean retry, TimeoutOperation<CoordinatorRecord> operation) {
            record(key, delay, unit);
            context.timer.schedule(key, delay, unit, retry, operation);
        }

        @Override
        public void schedule(String key, long delay, TimeUnit unit, boolean retry, long retryBackoff,
                             TimeoutOperation<CoordinatorRecord> operation) {
            record(key, delay, unit);
            context.timer.schedule(key, delay, unit, retry, retryBackoff, operation);
        }

        @Override
        public void scheduleIfAbsent(String key, long delay, TimeUnit unit, boolean retry, TimeoutOperation<CoordinatorRecord> operation) {
            if (!context.timer.isScheduled(key)) record(key, delay, unit);
            context.timer.scheduleIfAbsent(key, delay, unit, retry, operation);
        }

        @Override
        public void cancel(String key) {
            long[] schedule = context.timerSchedules.get(key);
            if (schedule != null) schedule[1] = -1;
            context.timer.cancel(key);
        }

        @Override
        public boolean isScheduled(String key) {
            return context.timer.isScheduled(key);
        }
    }

    private static List<String> labels(Batch batch) {
        return batch.ops.stream().map(BatchOp::label).toList();
    }

    /**
     * A {@link Timer} on the simulation clock for the {@link CoordinatorTimerImpl}.
     */
    private final class SimTimer implements Timer {
        private final Context context;

        SimTimer(Context context) {
            this.context = context;
        }

        @Override
        public void add(TimerTask timerTask) {
            TimerTaskEntry entry = new TimerTaskEntry(timerTask, time.milliseconds() + timerTask.delayMs);
            hooks.schedule(timerTask.delayMs, "coordinator timer", () -> {
                if (!entry.cancelled() && context.state != ContextState.CLOSED && context.state != ContextState.FAILED) {
                    timerTask.run();
                }
            });
        }

        @Override
        public boolean advanceClock(long timeoutMs) {
            return false;
        }

        @Override
        public int size() {
            return 0;
        }

        @Override
        public void close() { }
    }

    /**
     * The thread pool of the coordinator executor of a broker: a task runs on the simulation
     * clock after a delay.
     */
    private final class SimExecutorService extends AbstractExecutorService {
        private final Broker broker;

        SimExecutorService(Broker broker) {
            this.broker = broker;
        }

        @Override
        public void execute(Runnable command) {
            hooks.schedule(hooks.executorDelayMs(), "coordinator executor task on node " + broker.node, command);
        }

        @Override
        public void shutdown() { }

        @Override
        public List<Runnable> shutdownNow() {
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
        }
    }

    private final Time time;
    private final Hooks hooks;
    private final GroupCoordinatorConfig config;
    private final int maxMessageBytes;
    // When positive, max.message.bytes is this factor of the largest batch without conversion.
    private double maxMessageBytesFactor;
    private final GroupConfigManager groupConfigManager;
    private final GroupCoordinatorMetrics metrics;
    private final List<String> consumerGroupAssignors;
    private final HeartbeatSimCluster cluster;
    // The latest metadata image, which the runtime of every broker has (CoordinatorRuntime#metadataImage).
    private CoordinatorMetadataImage metadataImage;

    private final HeartbeatSimLog log;
    private final TreeMap<Integer, Broker> brokers = new TreeMap<>();
    // The leader that the controller elected, -1 during a leader change.
    private int leaderNode = -1;
    // The broker whose appends extend the log, and the number of times the log changed hands.
    private int logOwner = -1;
    private int ownership;
    private int generation;
    private int leaderships;
    // Replication: the time of the last scheduled fetch, and the end of the lag of a follower.
    private long lastReplicationMs;
    private long lagUntilMs;
    // The state of the previous leader when it stopped writing to the log.
    private LastState lastState;
    // The coordinator whose operation runs, if any.
    private Context running;
    // For the tests: the loads compared with the previous leader's state, and the largest batches.
    private int loadsCompared;
    private int maxBatchBytes;
    private int maxConversionBatchBytes;

    public HeartbeatSimCoordinator(
        Time time,
        Hooks hooks,
        Map<String, Object> configs,
        int maxMessageBytes,
        HeartbeatSimCluster cluster
    ) {
        this(time, hooks, configs, maxMessageBytes, cluster, new HeartbeatSimListLog());
    }

    public HeartbeatSimCoordinator(
        Time time,
        Hooks hooks,
        Map<String, Object> configs,
        int maxMessageBytes,
        HeartbeatSimCluster cluster,
        HeartbeatSimLog log
    ) {
        this.time = time;
        this.hooks = hooks;
        this.config = GroupCoordinatorConfigTest.createConfig(configs);
        this.maxMessageBytes = maxMessageBytes;
        this.groupConfigManager = new GroupConfigManager(config, new ShareGroupConfig(new AbstractConfig(
            Utils.mergeConfigs(List.of(ShareGroupConfig.CONFIG_DEF, GroupCoordinatorConfig.CONFIG_DEF)),
            Map.of()
        )));
        this.metrics = new GroupCoordinatorMetrics();
        this.consumerGroupAssignors = config.consumerGroupAssignors().stream().map(ConsumerGroupPartitionAssignor::name).toList();
        this.cluster = cluster;
        this.metadataImage = cluster.coordinatorImage();
        this.log = log;
    }

    private Broker broker(int node) {
        return brokers.computeIfAbsent(node, Broker::new);
    }

    /**
     * Sizes max.message.bytes for the writes of the group without conversion: the factor of the
     * largest such batch so far, at least {@link #MIN_RELATIVE_MAX_MESSAGE_BYTES}. A batch
     * without conversion always fits; the conversions of the group may not.
     */
    public void relativeMaxMessageBytes(double factor) {
        this.maxMessageBytesFactor = factor;
    }

    /** The smallest value of max.message.bytes sized for the writes of the group. */
    static final int MIN_RELATIVE_MAX_MESSAGE_BYTES = 512;

    /** The current value of max.message.bytes. */
    int maxMessageBytes() {
        if (maxMessageBytesFactor <= 0) return maxMessageBytes;
        return Math.max(MIN_RELATIVE_MAX_MESSAGE_BYTES, (int) (maxMessageBytesFactor * maxBatchBytes));
    }

    // ---------------------------------------------------------------------------------------------
    // The partition: leadership, appends and replication.
    // ---------------------------------------------------------------------------------------------

    /**
     * The first election: the broker leads the partition and loads its log.
     */
    public void elect(int nodeId, long loadDurationMs) {
        if (leaderNode >= 0) throw new IllegalStateException("Coordinator already elected");
        elect(nodeId, loadDurationMs, candidates -> candidates.get(candidates.size() - 1));
    }

    /**
     * The controller moves the partition to {@code node}. The previous leader learns it after
     * {@code deposedMs} (at once if it is the new leader too) and keeps serving until then; the
     * new leader learns it after {@code electionDelayMs}, keeps the log up to the offset chosen
     * among the candidates (the high watermark and the batch ends above it, in order), and loads
     * it for {@code loadDurationMs}.
     */
    public void failover(
        int node,
        long electionDelayMs,
        long loadDurationMs,
        long deposedMs,
        Function<List<Long>, Long> keptOffset
    ) {
        if (leaderNode < 0) return;
        int previous = leaderNode;
        leaderNode = -1;
        if (deposedMs <= 0 || node == previous) {
            becomeFollower(previous);
        } else {
            hooks.trace("node " + previous + " keeps serving as a deposed leader for " + deposedMs + " ms");
            int leadership = broker(previous).leadership;
            hooks.schedule(deposedMs, "node " + previous + " learns it lost the leadership", () -> {
                // Unless it learned it already, or leads again since.
                if (broker(previous).leadership == leadership) becomeFollower(previous);
            });
        }
        hooks.schedule(electionDelayMs, "elect", () -> elect(node, loadDurationMs, keptOffset));
    }

    /**
     * The log directory of the leader fails: its appends fail until it learns that it lost the
     * partition, at the failover that the simulation schedules.
     */
    public void failLogDir() {
        if (leaderNode < 0) return;
        Broker b = broker(leaderNode);
        b.logDirFailed = true;
        // ListenerAdapter#onFailed
        if (b.context != null) b.context.listenerActive = false;
        hooks.trace("the log directory of node " + b.node + " fails");
    }

    /**
     * A follower lags: the high watermark does not move for the duration, and the batches
     * written in the meantime are committed in order when it catches up.
     */
    public void lagReplication(long durationMs) {
        lagUntilMs = Math.max(lagUntilMs, time.milliseconds() + durationMs);
        hooks.trace("a follower lags for " + durationMs + " ms");
    }

    /**
     * The coordinator thread of the leader is busy for the duration: its events wait.
     */
    public void stall(long durationMs) {
        if (leaderNode < 0) return;
        Broker b = broker(leaderNode);
        b.busyUntilMs = Math.max(b.busyUntilMs, time.milliseconds() + durationMs);
        hooks.trace("the coordinator thread of node " + b.node + " stalls for " + durationMs + " ms");
    }

    /**
     * GroupCoordinatorService#onMetadataUpdate on every broker: the runtime keeps the new image
     * for its next load and applies it to its coordinator of the partition in an event, if the
     * coordinator is active then (CoordinatorRuntime#onMetadataUpdate). Then each broker with a
     * coordinator of the partition deletes the offsets of the deleted topics by a write
     * operation (scheduleWriteAllOperation).
     */
    public void onMetadataUpdate(HeartbeatSimCluster.Change change) {
        metadataImage = change.image();
        List<GroupCoordinatorShard.DeletedTopic> deletedTopics = new ArrayList<>();
        change.deletedTopics().forEach((id, name) -> deletedTopics.add(new GroupCoordinatorShard.DeletedTopic(id, name)));
        hooks.schedule(0, "update image to version " + change.image().version(), () -> {
            for (Broker b : List.copyOf(brokers.values())) {
                if (b.context == null) continue;
                b.enqueueLast("UpdateImage(version=" + change.image().version() + ")", () -> {
                    Context context = b.context;
                    if (context != null && context.state == ContextState.ACTIVE) {
                        context.shard.onMetadataUpdate(change.delta(), change.image());
                    }
                });
            }
        });
        if (deletedTopics.isEmpty()) return;
        hooks.schedule(0, "on-topics-deleted", () -> {
            // The offsets stay unless the coordinator of the elected leader deletes them.
            int leader = leaderNode;
            if (leader < 0 || broker(leader).context == null) {
                hooks.onTopicsDeletedFailed(deletedTopics, new NotCoordinatorException("Not coordinator"));
            }
            for (Broker b : List.copyOf(brokers.values())) {
                if (b.context == null) continue;
                scheduleWrite(b.node, "on-topics-deleted", ctx -> ctx.shard.onTopicsDeleted(deletedTopics), ctx -> { },
                    (__, exception) -> {
                        if (exception != null && b.node == leader) hooks.onTopicsDeletedFailed(deletedTopics, exception);
                    });
            }
        });
    }

    private void elect(int node, long loadDurationMs, Function<List<Long>, Long> keptOffset) {
        Broker b = broker(node);
        // A broker applies the metadata in order: the loss of the previous leadership first.
        becomeFollower(node);
        Broker previousOwner = logOwner >= 0 ? broker(logOwner) : null;
        List<Long> candidates = new ArrayList<>();
        candidates.add(log.highWatermark());
        for (long end : batchEnds()) {
            if (end > log.highWatermark()) candidates.add(end);
        }
        long kept = keptOffset.apply(candidates);
        if (previousOwner != null && previousOwner.leader) {
            // The deposed leader keeps writing to its own copy of the log.
            previousOwner.ownLogEndOffset = log.logEndOffset();
            previousOwner.ownHighWatermark = log.highWatermark();
            captureLastState(previousOwner);
        }
        LastState previousState = lastState;
        lastState = null;
        if (kept < log.logEndOffset()) {
            hooks.trace("node " + node + " keeps the log up to " + kept + " of " + log.logEndOffset() + " (high watermark " +
                log.highWatermark() + ")");
        }
        log.truncateTo(kept);
        logOwner = node;
        ownership++;
        lastReplicationMs = 0;
        b.leader = true;
        b.leadership = ++leaderships;
        b.logDirFailed = false;
        leaderNode = node;
        // The followers truncate to the new leader's log and fetch from it.
        scheduleReplication(List.of());
        b.enqueueLast("Load", () -> {
            if (b.context != null && b.context.state != ContextState.CLOSED && b.context.state != ContextState.FAILED) return;
            startLoad(b, loadDurationMs, previousState);
        });
    }

    /**
     * Creates the coordinator of the broker, which loads the log for the duration.
     */
    private void startLoad(Broker b, long loadDurationMs, LastState previousState) {
        Context context = new Context(b, ++generation);
        b.context = context;
        hooks.schedule(loadDurationMs, "load coordinator", () -> load(context, previousState));
    }

    private List<Long> batchEnds() {
        List<Long> ends = new ArrayList<>();
        long offset = log.logStartOffset();
        while (offset < log.logEndOffset()) {
            Records records = log.read(offset, Integer.MAX_VALUE);
            if (records.sizeInBytes() == 0) break;
            for (RecordBatch batch : records.batches()) {
                ends.add(batch.nextOffset());
                offset = batch.nextOffset();
            }
        }
        return ends;
    }

    /**
     * The broker learns that it does not lead the partition anymore (ReplicaManager#applyDelta,
     * then GroupCoordinator#onResignation): its appends fail, and it unloads the coordinator.
     */
    private void becomeFollower(int node) {
        Broker b = broker(node);
        if (!b.leader) return;
        b.leader = false;
        if (logOwner == node) captureLastState(b);
        Context context = b.context;
        // ListenerAdapter#onBecomingFollower
        if (context != null) context.listenerActive = false;
        hooks.trace("node " + node + " is no longer the leader; it unloads the coordinator");
        b.enqueueLast("UnloadCoordinator", () -> {
            if (context != null && b.context == context) {
                context.unload();
                context.state = ContextState.CLOSED;
                b.context = null;
            }
        });
    }

    /**
     * Keeps the described state of the log owner when it stops writing to the log, to compare it
     * with what the next leader loads.
     */
    private void captureLastState(Broker b) {
        Context context = b.context;
        if (context == null || context.state != ContextState.ACTIVE) {
            lastState = null;
            return;
        }
        Set<String> classicGroups = new TreeSet<>();
        String state = describeState(context, null, classicGroups, Set.of());
        Map<String, String> outOfSync = new TreeMap<>(context.outOfSync);
        String stateInSync = describeState(context, null, new TreeSet<>(), outOfSync.keySet());
        lastState = new LastState(context.lastWrittenOffset, context.currentBatch != null, state, classicGroups, outOfSync, stateInSync);
    }

    /**
     * CoordinatorPartitionWriter#append: the broker appends the batch to its log as the leader.
     *
     * @return The offset after the batch.
     */
    private long appendToLog(Broker b, MemoryRecords records, boolean conversion, List<String> operations) {
        if (b.logDirFailed) {
            throw new KafkaStorageException("The log directory of " + COORDINATOR_PARTITION + " is offline on node " + b.node);
        }
        if (!b.leader) {
            throw new NotLeaderOrFollowerException("Leader not local for partition " + COORDINATOR_PARTITION + " on broker " + b.node);
        }
        long count = 0;
        for (MutableRecordBatch batch : records.batches()) {
            int limit = maxMessageBytes();
            if (maxMessageBytesFactor > 0 && !conversion) {
                // The limit was sized for the writes of the group without conversion.
                limit = Math.max(limit, batch.sizeInBytes());
            }
            if (batch.sizeInBytes() > limit) {
                throw new RecordTooLargeException("The record batch size in the append to " + COORDINATOR_PARTITION + " is " +
                    batch.sizeInBytes() + " bytes which exceeds the maximum configured value of " + limit + ").");
            }
            count += batch.lastOffset() - batch.baseOffset() + 1;
        }
        if (logOwner != b.node) {
            // A deposed leader: no follower fetches its writes.
            b.ownLogEndOffset += count;
            return b.ownLogEndOffset;
        }
        long baseOffset = log.append(records);
        scheduleReplication(operations);
        return baseOffset + count;
    }

    /**
     * The followers fetch the log as of now, in order: the high watermark reaches the current log
     * end once the slowest follower has fetched it.
     */
    private void scheduleReplication(List<String> operations) {
        long now = time.milliseconds();
        long fetchMs = Math.max(lastReplicationMs, Math.max(now, lagUntilMs) + hooks.replicationDelayMs(operations));
        lastReplicationMs = fetchMs;
        long target = log.logEndOffset();
        int owner = ownership;
        hooks.schedule(fetchMs - now, "replication", () -> replicate(owner, target));
    }

    private void replicate(int owner, long target) {
        if (owner != ownership || logOwner < 0) return;
        Broker b = broker(logOwner);
        // Without a leader, the high watermark does not move.
        if (!b.leader || b.logDirFailed) return;
        long before = log.highWatermark();
        log.updateHighWatermark(target);
        long highWatermark = log.highWatermark();
        if (highWatermark > before) onHighWatermarkUpdated(b, highWatermark);
    }

    /**
     * HighWatermarkListener#onHighWatermarkUpdated: the latest high watermark is applied by an
     * event at the front of the queue.
     */
    private void onHighWatermarkUpdated(Broker b, long offset) {
        Context context = b.context;
        if (context == null || !context.listenerActive) return;
        boolean enqueue = context.pendingHighWatermark == -1;
        context.pendingHighWatermark = offset;
        if (!enqueue) return;
        b.enqueueFirst("HighWatermarkUpdate", () -> {
            long highWatermark = context.pendingHighWatermark;
            context.pendingHighWatermark = -1;
            if (context.active()) {
                context.updateLastCommittedOffset(highWatermark);
                context.completeUpTo(highWatermark);
            }
        });
    }

    // ---------------------------------------------------------------------------------------------
    // The load.
    // ---------------------------------------------------------------------------------------------

    /**
     * CoordinatorLoaderImpl#load, then the completion of the load in the runtime.
     */
    private void load(Context context, LastState previousState) {
        Broker b = context.broker;
        if (b.context != context || context.state != ContextState.LOADING) return;
        Throwable error = null;
        if (logOwner != b.node || !b.leader || b.logDirFailed) {
            error = new NotLeaderOrFollowerException("Stopped loading records from " + COORDINATOR_PARTITION +
                " because the partition is not online or is no longer the leader.");
        } else {
            try {
                doLoad(context);
                if (previousState != null && !previousState.pendingBatch() && previousState.offset() == log.logEndOffset()) {
                    loadsCompared++;
                    String loaded = describeState(context, previousState.classicGroups(), new TreeSet<>(), Set.of());
                    if (!loaded.equals(previousState.state())) {
                        String detail = "at offset " + previousState.offset() + ": " + firstDifference(previousState.state(), loaded);
                        String loadedInSync = describeState(context, previousState.classicGroups(), new TreeSet<>(),
                            previousState.outOfSync().keySet());
                        if (!previousState.outOfSync().isEmpty() && loadedInSync.equals(previousState.stateInSync())) {
                            // Only the groups that the previous leader had out of sync with the log differ.
                            hooks.onLoadMismatchExplained(previousState.outOfSync(), detail);
                        } else {
                            hooks.onLoadMismatch(detail);
                        }
                    }
                }
            } catch (Throwable t) {
                hooks.onInternalError("load of coordinator " + context.generation, t);
                error = t;
            }
        }
        Throwable loadError = error;
        b.enqueueLast("CompleteLoad", () -> {
            if (b.context != context || context.state != ContextState.LOADING) return;
            if (loadError != null) {
                context.state = ContextState.FAILED;
                context.unload();
                b.context = null;
                return;
            }
            context.state = ContextState.ACTIVE;
            // The listener is registered without the current high watermark.
            context.listenerActive = b.leader && !b.logDirFailed;
            if (logOwner == b.node && log.highWatermark() > context.lastCommittedOffset) {
                hooks.onMissedHighWatermark("coordinator " + context.generation + " on node " + b.node + " activated with " +
                    "committed offset " + context.lastCommittedOffset + " below the high watermark " + log.highWatermark() +
                    " (log end " + log.logEndOffset() + ")");
            }
            try {
                context.shard.onLoaded(metadataImage);
            } catch (Throwable t) {
                hooks.onInternalError("onLoaded of coordinator " + context.generation, t);
                context.state = ContextState.FAILED;
                context.unload();
                b.context = null;
            }
        });
    }

    /**
     * CoordinatorLoaderImpl#doLoad: the fetch loop of a {@link Loader}. A replay error fails the load.
     */
    private void doLoad(Context context) {
        Loader loader = new Loader(log, context, hooks::onLoadReplayError, false);
        hooks.onLoadStarted(loader);
        boolean completed = false;
        try {
            while (!loader.done()) {
                loader.fetch();
                if (!loader.done()) hooks.onLoadFetch(loader);
            }
            completed = true;
        } finally {
            hooks.onLoadCompleted(loader, !completed);
        }
        hooks.trace("coordinator " + context.generation + " on node " + context.broker.node + " loaded " + loader.records() +
            " records (" + loader.bytes() + " bytes) up to " + loader.currentOffset() + "; committed " + context.lastCommittedOffset);
    }

    /** Receives the replay errors of a load. */
    interface ReplayErrorHandler {
        void onError(Loader loader, long offset, Throwable error);
    }

    /**
     * The fetch loop of {@code CoordinatorLoaderImpl#doLoad} and {@code #processMemoryRecords}, one
     * fetch at a time: each fetch reads whole batches from the current offset with the size of
     * {@code offsets.load.buffer.size}, replays their records, and moves the current offset to the
     * next offset of the last batch. The loop stops at the log end offset, or after a fetch that
     * read nothing. A replay error is reported, then fails the load, unless the load goes on after
     * the errors (the loads that check the log).
     */
    final class Loader {
        final HeartbeatSimLog source;
        final Context context;
        private final ReplayErrorHandler onReplayError;
        private final boolean continueOnReplayError;
        private final Map<Long, String> failedRecords = new TreeMap<>();
        private long currentOffset;
        private long lastCommittedOffset = -1L;
        private boolean readAtLeastOneRecord = true;
        private int fetches;
        private long numRecords;
        private long numBytes;
        // The end of the batch whose replay failed the load, or -1.
        private long failedBatchEnd = -1;

        Loader(HeartbeatSimLog source, Context context, ReplayErrorHandler onReplayError, boolean continueOnReplayError) {
            this.source = source;
            this.context = context;
            this.onReplayError = onReplayError;
            this.continueOnReplayError = continueOnReplayError;
            this.currentOffset = source.logStartOffset();
        }

        boolean done() {
            return failedBatchEnd >= 0 || !(currentOffset < source.logEndOffset() && readAtLeastOneRecord);
        }

        long currentOffset() {
            return currentOffset;
        }

        int fetches() {
            return fetches;
        }

        long records() {
            return numRecords;
        }

        long bytes() {
            return numBytes;
        }

        /** The end of the batch whose replay failed the load, or -1. */
        long failedBatchEnd() {
            return failedBatchEnd;
        }

        /** The type of the record at the offset, if its replay failed. */
        String failedRecord(long offset) {
            return failedRecords.getOrDefault(offset, "?");
        }

        void fetch() {
            fetches++;
            Records records = source.read(currentOffset, config.offsetsLoadBufferSize());
            readAtLeastOneRecord = records.sizeInBytes() > 0;
            MemoryRecords memoryRecords = (MemoryRecords) records;
            for (MutableRecordBatch batch : memoryRecords.batches()) {
                if (batch.isControlBatch()) {
                    for (Record record : batch) {
                        numRecords++;
                        ControlRecordType controlRecord = ControlRecordType.parse(record.key());
                        if (controlRecord == ControlRecordType.COMMIT) {
                            context.shard.replayEndTransactionMarker(batch.producerId(), batch.producerEpoch(), TransactionResult.COMMIT);
                        } else if (controlRecord == ControlRecordType.ABORT) {
                            context.shard.replayEndTransactionMarker(batch.producerId(), batch.producerEpoch(), TransactionResult.ABORT);
                        }
                    }
                } else {
                    for (Record record : batch) {
                        numRecords++;
                        CoordinatorRecord coordinatorRecord = null;
                        try {
                            coordinatorRecord = SERDE.deserialize(record.key(), record.value());
                        } catch (Deserializer.UnknownRecordTypeException ex) {
                            LOG.warn("Unknown record type {} while loading records. Ignoring it.", ex.unknownType());
                        } catch (RuntimeException ex) {
                            throw new RuntimeException("Deserializing record " + record + " failed.", ex);
                        }
                        if (coordinatorRecord != null) {
                            try {
                                context.shard.replay(record.offset(), batch.producerId(), batch.producerEpoch(), coordinatorRecord);
                            } catch (RuntimeException ex) {
                                failedRecords.put(record.offset(), coordinatorRecord.key().getClass().getSimpleName().replace("Key", "") +
                                    (coordinatorRecord.value() == null ? " tombstone" : ""));
                                if (!continueOnReplayError) failedBatchEnd = batch.nextOffset();
                                onReplayError.onError(this, record.offset(), ex);
                                if (!continueOnReplayError) {
                                    throw new RuntimeException("Replaying record " + coordinatorRecord + " at offset " + record.offset() +
                                        " failed.", ex);
                                }
                            }
                        }
                    }
                }
                currentOffset = batch.nextOffset();
                long currentHighWatermark = source.highWatermark();
                if (currentOffset >= currentHighWatermark) {
                    context.updateLastWrittenOffset(currentOffset);
                    if (currentHighWatermark > lastCommittedOffset) {
                        context.updateLastCommittedOffset(currentHighWatermark);
                        lastCommittedOffset = currentHighWatermark;
                    }
                } else if (currentOffset - lastCommittedOffset >= LOAD_COMMIT_INTERVAL_OFFSETS) {
                    context.updateLastWrittenOffset(currentOffset);
                    context.updateLastCommittedOffset(currentOffset);
                    lastCommittedOffset = currentOffset;
                }
            }
            numBytes += memoryRecords.sizeInBytes();
        }
    }

    /** A coordinator that no broker runs, which a load that checks the log replays into. */
    Context newReplica() {
        return new Context(new Broker(-1), -1);
    }

    /**
     * The active coordinator of the leader, when its state is the one of the log up to the
     * offset: it owns the log, has no batch in progress, and wrote up to the offset, all of it
     * committed.
     */
    Optional<Context> leaderAt(long offset) {
        if (leaderNode < 0 || logOwner != leaderNode) return Optional.empty();
        Context context = broker(leaderNode).context;
        if (context == null || context.state != ContextState.ACTIVE || context.currentBatch != null ||
            context.lastWrittenOffset != offset || context.lastCommittedOffset != offset) {
            return Optional.empty();
        }
        return Optional.of(context);
    }

    /**
     * The state that the records of the log determine: the consumer groups, some classic groups
     * and the committed offsets of every group. A classic group is persisted at the end of a
     * rebalance, so only the stable ones match the log.
     *
     * @param classicGroups The classic groups to describe, or null for the stable ones.
     * @param described     Collects the classic groups described.
     * @param offsetsOnly   The groups described by their committed offsets only.
     */
    private static String describeState(Context context, Set<String> classicGroups, Set<String> described, Set<String> offsetsOnly) {
        StringBuilder out = new StringBuilder();
        for (String groupId : new TreeSet<>(context.groupMetadataManager.groupIds())) {
            Group group;
            try {
                group = context.groupMetadataManager.group(groupId);
            } catch (Exception e) {
                continue;
            }
            if (!offsetsOnly.contains(groupId) && group instanceof ConsumerGroup consumerGroup) {
                out.append("consumer group ").append(groupId).append(" epoch ").append(consumerGroup.groupEpoch())
                    .append(" assignment epoch ").append(consumerGroup.assignmentEpoch()).append(" state ")
                    .append(consumerGroup.state()).append('\n');
                for (ConsumerGroupMember member : new TreeMap<>(consumerGroup.members()).values()) {
                    out.append("  member ").append(member.memberId()).append(" instance ").append(member.instanceId())
                        .append(" epoch ").append(member.memberEpoch()).append('/').append(member.previousMemberEpoch())
                        .append(' ').append(member.state())
                        .append(" topics ").append(new TreeSet<>(member.subscribedTopicNames()))
                        .append(" regex ").append(member.subscribedTopicRegex())
                        .append(" assignor ").append(member.serverAssignorName().orElse(null))
                        .append(" rebalance timeout ").append(member.rebalanceTimeoutMs())
                        .append(" classic ").append(member.classicMemberMetadata().map(m -> m.sessionTimeoutMs() + " " +
                            m.supportedProtocols().stream().map(p -> p.name()).toList()).orElse("no"))
                        .append(" assigned ").append(canonical(member.assignedPartitions()))
                        .append(" pending ").append(canonical(member.partitionsPendingRevocation()))
                        .append('\n');
                }
                new TreeMap<>(consumerGroup.targetAssignment()).forEach((memberId, assignment) ->
                    out.append("  target ").append(memberId).append(' ').append(canonical(assignment.partitions())).append('\n'));
            } else if (!offsetsOnly.contains(groupId) && group instanceof ClassicGroup classicGroup &&
                (classicGroups == null ? classicGroup.isInState(ClassicGroupState.STABLE) : classicGroups.contains(groupId))) {
                described.add(groupId);
                out.append("classic group ").append(groupId).append(" generation ").append(classicGroup.generationId())
                    .append(" protocol ").append(classicGroup.protocolName().orElse(null))
                    .append(" leader ").append(classicGroup.leaderOrNull()).append('\n');
                classicGroup.allMembers().stream().sorted((a, b) -> a.memberId().compareTo(b.memberId())).forEach(member ->
                    out.append("  member ").append(member.memberId()).append(" instance ").append(member.groupInstanceId().orElse(null))
                        .append(" assignment ").append(Arrays.hashCode(member.assignment())).append('\n'));
            }
            OffsetFetchResponseData.OffsetFetchResponseGroup offsets;
            try {
                offsets = context.shard.fetchOffsets(new OffsetFetchRequestData.OffsetFetchRequestGroup()
                    .setGroupId(groupId)
                    .setMemberId(null)
                    .setMemberEpoch(-1)
                    .setTopics(null), Long.MAX_VALUE);
            } catch (Exception e) {
                continue;
            }
            offsets.topics().stream().sorted((a, b) -> a.name().compareTo(b.name())).forEach(topic ->
                topic.partitions().stream().sorted((a, b) -> Integer.compare(a.partitionIndex(), b.partitionIndex())).forEach(p ->
                    out.append("  offset ").append(topic.name()).append('-').append(p.partitionIndex()).append(' ')
                        .append(p.committedOffset()).append(" epoch ").append(p.committedLeaderEpoch()).append(" metadata ")
                        .append(p.metadata()).append('\n')));
        }
        return out.toString();
    }

    /**
     * The partitions by topic id in a stable order: sets of partitions, or partition epochs by
     * partition.
     */
    private static Map<String, Object> canonical(Map<Uuid, ?> partitions) {
        Map<String, Object> sorted = new TreeMap<>();
        partitions.forEach((topicId, indexes) -> sorted.put(topicId.toString(),
            indexes instanceof Map<?, ?> epochs ? new TreeMap<>(epochs) : new TreeSet<>((Collection<?>) indexes)));
        return sorted;
    }

    private static String firstDifference(String expected, String actual) {
        String[] expectedLines = expected.split("\n");
        String[] actualLines = actual.split("\n");
        for (int i = 0; i < Math.max(expectedLines.length, actualLines.length); i++) {
            String e = i < expectedLines.length ? expectedLines[i] : "<none>";
            String a = i < actualLines.length ? actualLines[i] : "<none>";
            if (!e.equals(a)) return "the previous leader had [" + e + "] but the new leader loaded [" + a + "]";
        }
        return "the states differ";
    }

    /**
     * @return The type of every group of the coordinator, by group id.
     */
    private static Map<String, String> groupTypes(Context context) {
        Map<String, String> types = new TreeMap<>();
        for (String groupId : context.groupMetadataManager.groupIds()) {
            try {
                types.put(groupId, context.groupMetadataManager.group(groupId).type().toString());
            } catch (Exception e) {
                // The group was removed.
            }
        }
        return types;
    }

    private static boolean conversion(Map<String, String> before, Map<String, String> after) {
        for (Map.Entry<String, String> entry : before.entrySet()) {
            String type = after.get(entry.getKey());
            if (type != null && !type.equals(entry.getValue())) return true;
        }
        return false;
    }

    // ---------------------------------------------------------------------------------------------
    // State of the coordinator.
    // ---------------------------------------------------------------------------------------------

    public Status status() {
        if (leaderNode < 0) return Status.NONE;
        Context context = broker(leaderNode).context;
        return context != null && context.state == ContextState.ACTIVE ? Status.ACTIVE : Status.LOADING;
    }

    public int coordinatorNodeId() {
        return leaderNode;
    }

    /** The number of elections of a leader so far. */
    public int elections() {
        return generation;
    }

    /**
     * KafkaApis#getCoordinator on the broker: the leader of the partition in the metadata of the
     * broker. A deposed leader still names itself.
     */
    public Optional<Integer> findCoordinator(int nodeId) {
        Broker b = brokers.get(nodeId);
        if (b != null && b.leader && b.node != leaderNode && b.context != null) return Optional.of(nodeId);
        return leaderNode < 0 ? Optional.empty() : Optional.of(leaderNode);
    }

    public long logEndOffset() {
        return log.logEndOffset();
    }

    public long highWatermark() {
        return log.highWatermark();
    }

    /** The log of the partition, for the tests. */
    HeartbeatSimLog log() {
        return log;
    }

    /** The committed offset of the active coordinator of the leader, if any. */
    OptionalLong lastCommittedOffset() {
        return stateContext().map(context -> OptionalLong.of(context.lastCommittedOffset)).orElse(OptionalLong.empty());
    }

    /**
     * Whether the active coordinator has a session, join or sync timeout for the member of the
     * consumer group.
     */
    boolean hasMemberTimeout(String groupId, String memberId) {
        return stateContext().map(context -> context.timer.isScheduled(GroupMetadataManager.groupSessionTimeoutKey(groupId, memberId)) ||
            context.timer.isScheduled(GroupMetadataManager.consumerGroupJoinKey(groupId, memberId)) ||
            context.timer.isScheduled(GroupMetadataManager.consumerGroupSyncKey(groupId, memberId))).orElse(true);
    }

    /** The number of loads compared with the state of the previous leader. */
    int loadsCompared() {
        return loadsCompared;
    }

    /** The size of the largest batch written, with or without a conversion of a group. */
    int maxBatchBytes(boolean conversion) {
        return conversion ? maxConversionBatchBytes : maxBatchBytes;
    }

    /** The offset of the partition committed by the group, in the latest state of the active coordinator. */
    Optional<Long> committedOffset(String groupId, TopicPartition partition) {
        return stateContext().flatMap(context -> {
            OffsetFetchResponseData.OffsetFetchResponseGroup offsets = context.shard.fetchOffsets(
                new OffsetFetchRequestData.OffsetFetchRequestGroup()
                    .setGroupId(groupId)
                    .setMemberId(null)
                    .setMemberEpoch(-1)
                    .setTopics(null),
                Long.MAX_VALUE
            );
            return offsets.topics().stream()
                .filter(topic -> topic.name().equals(partition.topic()))
                .flatMap(topic -> topic.partitions().stream())
                .filter(p -> p.partitionIndex() == partition.partition())
                .map(OffsetFetchResponseData.OffsetFetchResponsePartitions::committedOffset)
                .findFirst();
        });
    }

    /**
     * The coordinator whose operation runs, or else the active coordinator of the leader: its
     * generation, which tells which coordinator answered a request. -1 without one.
     */
    public int incarnation() {
        return stateContext().map(context -> context.generation).orElse(-1);
    }

    /** The context whose operation runs, or the active coordinator of the leader. */
    private Optional<Context> stateContext() {
        if (running != null) return Optional.of(running);
        if (leaderNode < 0) return Optional.empty();
        Context context = broker(leaderNode).context;
        return context != null && context.state == ContextState.ACTIVE ? Optional.of(context) : Optional.empty();
    }

    /**
     * @return The consumer group in the latest state of the coordinator whose operation runs, or
     *         of the active coordinator, if any.
     */
    public Optional<ConsumerGroup> consumerGroup(String groupId) {
        return stateContext().flatMap(context -> consumerGroup(context, groupId));
    }

    private static Optional<ConsumerGroup> consumerGroup(Context context, String groupId) {
        try {
            return Optional.of(context.groupMetadataManager.consumerGroup(groupId, Long.MAX_VALUE));
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    /**
     * @return The classic group in the latest state of the coordinator whose operation runs, or
     *         of the active coordinator, if any.
     */
    public Optional<ClassicGroup> classicGroup(String groupId) {
        return stateContext().flatMap(context -> {
            try {
                return Optional.of(context.groupMetadataManager.classicGroup(groupId, Long.MAX_VALUE));
            } catch (Exception e) {
                return Optional.empty();
            }
        });
    }

    // ---------------------------------------------------------------------------------------------
    // Runtime.
    // ---------------------------------------------------------------------------------------------

    /**
     * CoordinatorRuntime#scheduleWriteOperation on the broker {@code nodeId}: the operation runs
     * on the coordinator of the partition when the event queue reaches it.
     *
     * @param afterReplay Called once the records of the operation are replayed.
     */
    private <T> void scheduleWrite(
        int nodeId,
        String name,
        Function<Context, CoordinatorResult<T, CoordinatorRecord>> op,
        Consumer<Context> afterReplay,
        BiConsumer<T, Throwable> callback
    ) {
        Broker b = broker(nodeId);
        Object request = hooks.currentRequest();
        b.enqueueLast(name, () -> runWrite(b, null, name, request, op, afterReplay, callback));
    }

    /**
     * CoordinatorWriteEvent#run. A timer operation is bound to its coordinator.
     */
    private <T> void runWrite(
        Broker b,
        Context expected,
        String name,
        Object request,
        Function<Context, CoordinatorResult<T, CoordinatorRecord>> op,
        Consumer<Context> afterReplay,
        BiConsumer<T, Throwable> callback
    ) {
        Context context = b.context;
        if (context == null || (expected != null && context != expected) || context.state != ContextState.ACTIVE) {
            callback.accept(null, context != null && context.state == ContextState.LOADING && expected == null ?
                new CoordinatorLoadInProgressException("Loading") : new NotCoordinatorException("Not coordinator"));
            return;
        }
        Object previousRequest = hooks.currentRequest();
        Context previousRunning = running;
        hooks.restoreRequest(request);
        running = context;
        Object[] result = new Object[1];
        Deferred event = new Deferred(error -> {
            @SuppressWarnings("unchecked")
            CoordinatorResult<T, CoordinatorRecord> r = (CoordinatorResult<T, CoordinatorRecord>) result[0];
            completeWrite(r, error, callback);
        });
        try {
            String label = hooks.requestLabel().isEmpty() ? name : hooks.requestLabel();
            Map<String, String> typesBefore = groupTypes(context);
            CoordinatorResult<T, CoordinatorRecord> r = op.apply(context);
            result[0] = r;
            context.append(label, request, r, event, typesBefore, afterReplay);
            if (!event.done) scheduleTimeout(b, context, name, label, request, r.records(), event);
        } catch (Throwable t) {
            event.complete(t);
        } finally {
            running = previousRunning;
            hooks.restoreRequest(previousRequest);
        }
    }

    /**
     * The OperationTimeout of a write: the operation fails, its records stay in the log.
     */
    private void scheduleTimeout(Broker b, Context context, String name, String label, Object request, List<CoordinatorRecord> records,
                                 Deferred event) {
        long timeoutMs = config.offsetCommitTimeoutMs();
        hooks.schedule(timeoutMs, "write timeout", () -> {
            if (event.done) return;
            b.enqueueLast("OperationTimeout(" + name + ")", () -> {
                if (event.done) return;
                event.complete(new TimeoutException(name + " timed out after " + timeoutMs + "ms"));
                // Only the records of the log owner get committed later.
                boolean inLog = b.context == context && logOwner == b.node;
                if (inLog && name.equals("classic-group-join")) {
                    // The classic group reverts in memory the JoinGroup whose write failed, whose
                    // records get committed (static-replacement-reverted-after-timeout).
                    for (CoordinatorRecord record : records) {
                        if (record.key() instanceof GroupMetadataKey key) {
                            context.outOfSync.put(key.group(), "static-replacement-reverted-after-timeout");
                        }
                    }
                }
                Object previousRequest = hooks.currentRequest();
                Context previousRunning = running;
                hooks.restoreRequest(request);
                running = context;
                try {
                    hooks.onWriteTimeout(label, inLog);
                } finally {
                    running = previousRunning;
                    hooks.restoreRequest(previousRequest);
                }
            });
        });
    }

    /**
     * CoordinatorWriteEvent#complete: the append future completes before the operation.
     */
    private static <T> void completeWrite(CoordinatorResult<T, CoordinatorRecord> result, Throwable error, BiConsumer<T, Throwable> callback) {
        CompletableFuture<Void> appendFuture = result != null ? result.appendFuture() : null;
        if (appendFuture != null) {
            if (error == null) appendFuture.complete(null);
            else appendFuture.completeExceptionally(error);
        }
        callback.accept(error == null && result != null ? result.response() : null, error);
    }

    /**
     * CoordinatorReadEvent#run on the broker {@code nodeId}: the operation reads the committed
     * state.
     */
    private <T> void scheduleRead(int nodeId, String name, Function<Context, T> op, BiConsumer<T, Throwable> callback) {
        Broker b = broker(nodeId);
        b.enqueueLast(name, () -> {
            Context context = b.context;
            if (context == null || context.state != ContextState.ACTIVE) {
                callback.accept(null, context != null && context.state == ContextState.LOADING ?
                    new CoordinatorLoadInProgressException("Loading") : new NotCoordinatorException("Not coordinator"));
                return;
            }
            T response;
            try {
                response = op.apply(context);
            } catch (Throwable t) {
                callback.accept(null, t);
                return;
            }
            callback.accept(response, null);
        });
    }

    // ---------------------------------------------------------------------------------------------
    // Requests.
    // ---------------------------------------------------------------------------------------------

    private static RequestContext context(ApiKeys key, short version, String clientId) {
        return new RequestContext(
            new RequestHeader(key, version, clientId, 0),
            "1",
            InetAddress.getLoopbackAddress(),
            KafkaPrincipal.ANONYMOUS,
            ListenerName.forSecurityProtocol(SecurityProtocol.PLAINTEXT),
            SecurityProtocol.PLAINTEXT,
            ClientInformation.EMPTY,
            false
        );
    }

    /**
     * GroupCoordinatorService#consumerGroupHeartbeat on the broker {@code nodeId}.
     */
    public void consumerGroupHeartbeat(
        int nodeId,
        short version,
        String clientId,
        ConsumerGroupHeartbeatRequestData request,
        Consumer<ConsumerGroupHeartbeatResponseData> respond
    ) {
        consumerGroupHeartbeat(nodeId, version, clientId, request, () -> { }, respond);
    }

    /**
     * GroupCoordinatorService#consumerGroupHeartbeat on the broker {@code nodeId}.
     *
     * @param beforeOperation Runs when the operation starts, with the state of its coordinator.
     */
    public void consumerGroupHeartbeat(
        int nodeId,
        short version,
        String clientId,
        ConsumerGroupHeartbeatRequestData request,
        Runnable beforeOperation,
        Consumer<ConsumerGroupHeartbeatResponseData> respond
    ) {
        try {
            throwIfConsumerGroupHeartbeatRequestIsInvalid(request);
        } catch (Throwable ex) {
            ApiError apiError = ApiError.fromThrowable(ex);
            respond.accept(new ConsumerGroupHeartbeatResponseData()
                .setErrorCode(apiError.error().code())
                .setErrorMessage(apiError.message()));
            return;
        }
        RequestContext context = context(ApiKeys.CONSUMER_GROUP_HEARTBEAT, version, clientId);
        ConsumerGroupMember[] before = new ConsumerGroupMember[1];
        // The preferred assignor of the group and the one computed for the member without a
        // change (ConsumerGroup#computePreferredServerAssignor), and the group epoch.
        String[] assignors = new String[2];
        int[] groupEpoch = new int[1];
        SubscriptionTypeCheck subscriptionTypeCheck = new SubscriptionTypeCheck(request.groupId());
        scheduleWrite(nodeId, "consumer-group-heartbeat", ctx -> {
            beforeOperation.run();
            before[0] = member(ctx, request.groupId(), request.memberId());
            subscriptionTypeCheck.before(ctx);
            consumerGroup(ctx, request.groupId()).ifPresent(group -> {
                groupEpoch[0] = group.groupEpoch();
                if (before[0] != null) {
                    assignors[0] = group.preferredServerAssignor().orElse(null);
                    assignors[1] = group.computePreferredServerAssignor(before[0], before[0]).orElse(null);
                }
            });
            return ctx.shard.consumerGroupHeartbeat(context, request);
        }, ctx -> {
            ConsumerGroupMember after = member(ctx, request.groupId(), request.memberId());
            hooks.onHeartbeatApplied(request, before[0], after);
            int groupEpochAfter = consumerGroup(ctx, request.groupId()).map(ConsumerGroup::groupEpoch).orElse(-1);
            subscriptionTypeCheck.after(ctx, request.memberId(), "heartbeat at epoch " + request.memberEpoch() +
                (request.subscribedTopicRegex() != null ? " with regex '" + request.subscribedTopicRegex() + "'" : ""));
            if (before[0] != null && after != null && !Objects.equals(assignors[0], assignors[1]) &&
                before[0].serverAssignorName().equals(after.serverAssignorName()) && groupEpochAfter > groupEpoch[0]) {
                hooks.onPreferredAssignorFlip(request, assignors[0], assignors[1], groupEpoch[0], groupEpochAfter);
            }
        }, (response, exception) -> {
            if (exception != null) {
                maybeInternalError("consumer-group-heartbeat " + request, exception);
                respond.accept(handleOperationException(
                    "consumer-group-heartbeat",
                    request,
                    exception,
                    (err, message) -> new ConsumerGroupHeartbeatResponseData()
                        .setErrorCode(err.code())
                        .setErrorMessage(message),
                    LOG
                ));
            } else {
                respond.accept(response);
            }
        });
    }

    private static ConsumerGroupMember member(Context context, String groupId, String memberId) {
        return consumerGroup(context, groupId).map(group -> group.members().get(memberId)).orElse(null);
    }

    /**
     * Checks that a request that computes the target assignment of a consumer group uses the
     * subscription type of the group with the member of the request. The coordinator updates the
     * subscription type that it uses when it updates the metadata refresh deadline
     * (GroupMetadataManager#updateSubscriptionMetadata); otherwise it uses the one of the group
     * before the request.
     */
    private final class SubscriptionTypeCheck {
        private final String groupId;
        private SubscriptionType subscriptionType;
        private Object refreshDeadline;
        private int assignmentEpoch;

        SubscriptionTypeCheck(String groupId) {
            this.groupId = groupId;
        }

        void before(Context context) {
            consumerGroup(context, groupId).ifPresent(group -> {
                subscriptionType = group.subscriptionType();
                refreshDeadline = group.metadataRefreshDeadline();
                assignmentEpoch = group.assignmentEpoch();
            });
        }

        void after(Context context, String memberId, String request) {
            consumerGroup(context, groupId).ifPresent(group -> {
                if (subscriptionType != null && group.assignmentEpoch() > assignmentEpoch &&
                    group.metadataRefreshDeadline() == refreshDeadline && group.subscriptionType() != subscriptionType) {
                    hooks.onStaleSubscriptionType(memberId, request, subscriptionType, group.subscriptionType(), group.assignmentEpoch());
                }
            });
        }
    }

    /**
     * GroupCoordinatorService#throwIfConsumerGroupHeartbeatRequestIsInvalid for the latest
     * version.
     */
    private void throwIfConsumerGroupHeartbeatRequestIsInvalid(ConsumerGroupHeartbeatRequestData request) {
        throwIfIdsAreInvalid(request);
        if (request.memberEpoch() == 0) {
            throwIfJoinRequestIsInvalid(request);
        } else if (request.memberEpoch() == LEAVE_GROUP_STATIC_MEMBER_EPOCH) {
            if (request.instanceId() == null) throw new InvalidRequestException("InstanceId can't be null.");
        } else if (request.memberEpoch() < LEAVE_GROUP_STATIC_MEMBER_EPOCH) {
            throw new InvalidRequestException("MemberEpoch is invalid.");
        }

        if (request.serverAssignor() != null && !consumerGroupAssignors.contains(request.serverAssignor())) {
            throw new UnsupportedAssignorException("ServerAssignor " + request.serverAssignor() + " is not supported.");
        }
        if (request.memberEpoch() == LEAVE_GROUP_MEMBER_EPOCH && request.memberId().isEmpty()) {
            throw new InvalidRequestException("MemberId can't be empty.");
        }
    }

    private static void throwIfIdsAreInvalid(ConsumerGroupHeartbeatRequestData request) {
        if (request.memberId().isEmpty()) throw new InvalidRequestException("MemberId can't be empty.");
        if (request.groupId().isEmpty()) throw new InvalidRequestException("GroupId can't be empty.");
        if (request.instanceId() != null && request.instanceId().isEmpty()) throw new InvalidRequestException("InstanceId can't be empty.");
        if (request.rackId() != null && request.rackId().isEmpty()) throw new InvalidRequestException("RackId can't be empty.");
    }

    private static void throwIfJoinRequestIsInvalid(ConsumerGroupHeartbeatRequestData request) {
        if (request.rebalanceTimeoutMs() == -1) {
            throw new InvalidRequestException("RebalanceTimeoutMs must be provided in first request.");
        }
        if (request.topicPartitions() == null || !request.topicPartitions().isEmpty()) {
            throw new InvalidRequestException("TopicPartitions must be empty when (re-)joining.");
        }
        if (request.subscribedTopicNames() == null && request.subscribedTopicRegex() == null) {
            throw new InvalidRequestException("Either SubscribedTopicNames or SubscribedTopicRegex must" +
                " be non-null when (re-)joining.");
        }
    }

    /**
     * GroupCoordinatorService#joinGroup on the broker {@code nodeId}. The shard completes the
     * response, maybe after the operation: when the join phase of a classic group completes.
     *
     * @param beforeOperation Runs when the operation starts, with the state of its coordinator.
     * @param afterOperation  Runs once the operation ran and its records, if any, are replayed.
     */
    public void joinGroup(
        int nodeId,
        short version,
        String clientId,
        JoinGroupRequestData request,
        Runnable beforeOperation,
        Runnable afterOperation,
        Consumer<JoinGroupResponseData> respond
    ) {
        if (request.sessionTimeoutMs() < config.classicGroupMinSessionTimeoutMs() ||
            request.sessionTimeoutMs() > config.classicGroupMaxSessionTimeoutMs()) {
            respond.accept(new JoinGroupResponseData().setMemberId(request.memberId()).setErrorCode(Errors.INVALID_SESSION_TIMEOUT.code()));
            return;
        }
        RequestContext context = context(ApiKeys.JOIN_GROUP, version, clientId);
        CompletableFuture<JoinGroupResponseData> responseFuture = new CompletableFuture<>();
        respondLater(responseFuture, "classic-group-join response", respond);
        SubscriptionTypeCheck subscriptionTypeCheck = new SubscriptionTypeCheck(request.groupId());
        scheduleWrite(nodeId, "classic-group-join", ctx -> {
            beforeOperation.run();
            subscriptionTypeCheck.before(ctx);
            boolean emptyConsumerGroup = consumerGroup(ctx, request.groupId()).map(ConsumerGroup::isEmpty).orElse(false);
            CoordinatorResult<Boolean, CoordinatorRecord> result = ctx.shard.classicGroupJoin(context, request, responseFuture, true);
            if (emptyConsumerGroup && result.records().isEmpty() && ctx.groupMetadataManager.maybeGroup(request.groupId(), Long.MAX_VALUE) == null) {
                hooks.onGroupRemovedWithoutRecords(request.groupId(), "a classic JoinGroup with member id " + request.memberId());
            }
            // An operation without records, e.g. one that adds a member to a classic group that
            // waits for the join phase to complete, is not replayed.
            if (result.records().isEmpty()) afterOperation.run();
            return result;
        }, ctx -> {
            afterOperation.run();
            subscriptionTypeCheck.after(ctx, request.memberId(), "JoinGroup");
        }, (__, exception) -> {
            if (exception != null && !responseFuture.isDone()) {
                maybeInternalError("classic-group-join " + request, exception);
                responseFuture.complete(handleOperationException(
                    "classic-group-join",
                    request,
                    exception,
                    (err, message) -> new JoinGroupResponseData().setErrorCode(err.code()),
                    LOG
                ));
            }
        });
    }

    /**
     * KafkaApis#handleSyncGroupRequest and GroupCoordinatorService#syncGroup on the broker
     * {@code nodeId}. The shard completes the response, maybe after the operation: when the
     * leader of a classic group sends the assignment.
     *
     * @param beforeOperation Runs when the operation starts, with the state of its coordinator.
     */
    public void syncGroup(
        int nodeId,
        short version,
        String clientId,
        SyncGroupRequestData request,
        Runnable beforeOperation,
        Consumer<SyncGroupResponseData> respond
    ) {
        if (version >= 5 && (request.protocolType() == null || request.protocolName() == null)) {
            respond.accept(new SyncGroupResponseData().setErrorCode(Errors.INCONSISTENT_GROUP_PROTOCOL.code()));
            return;
        }
        RequestContext context = context(ApiKeys.SYNC_GROUP, version, clientId);
        CompletableFuture<SyncGroupResponseData> responseFuture = new CompletableFuture<>();
        respondLater(responseFuture, "classic-group-sync response", respond);
        scheduleWrite(nodeId, "classic-group-sync", ctx -> {
            beforeOperation.run();
            return ctx.shard.classicGroupSync(context, request, responseFuture);
        }, ctx -> { }, (__, exception) -> {
            if (exception != null && !responseFuture.isDone()) {
                maybeInternalError("classic-group-sync " + request, exception);
                responseFuture.complete(handleOperationException(
                    "classic-group-sync",
                    request,
                    exception,
                    (err, message) -> new SyncGroupResponseData().setErrorCode(err.code()),
                    LOG
                ));
            }
        });
    }

    /**
     * GroupCoordinatorService#heartbeat on the broker {@code nodeId}.
     */
    public void heartbeat(
        int nodeId,
        short version,
        String clientId,
        HeartbeatRequestData request,
        Consumer<HeartbeatResponseData> respond
    ) {
        RequestContext context = context(ApiKeys.HEARTBEAT, version, clientId);
        scheduleWrite(nodeId, "classic-group-heartbeat", ctx -> ctx.shard.classicGroupHeartbeat(context, request), ctx -> { },
            (response, exception) -> {
                if (exception != null) {
                    maybeInternalError("classic-group-heartbeat " + request, exception);
                    respond.accept(handleOperationException(
                        "classic-group-heartbeat",
                        request,
                        exception,
                        // The group is still loading, so blindly respond.
                        (err, message) -> new HeartbeatResponseData().setErrorCode(
                            (err == Errors.COORDINATOR_LOAD_IN_PROGRESS ? Errors.NONE : err).code()),
                        LOG
                    ));
                } else {
                    respond.accept(response);
                }
            });
    }

    /**
     * GroupCoordinatorService#deleteGroups for one group, from an admin client.
     */
    public void deleteGroup(int nodeId, String groupId, Consumer<Errors> respond) {
        if (nodeId < 0) {
            respond.accept(Errors.COORDINATOR_NOT_AVAILABLE);
            return;
        }
        RequestContext context = context(ApiKeys.DELETE_GROUPS, ApiKeys.DELETE_GROUPS.latestVersion(), "admin");
        scheduleWrite(nodeId, "delete-groups", ctx -> ctx.shard.deleteGroups(context, List.of(groupId)), ctx -> { },
            (result, exception) -> {
                if (exception != null) {
                    maybeInternalError("delete-groups " + groupId, exception);
                    respond.accept(Errors.forException(exception));
                } else {
                    DeleteGroupsResponseData.DeletableGroupResult groupResult = result.find(groupId);
                    respond.accept(groupResult == null ? Errors.UNKNOWN_SERVER_ERROR : Errors.forCode(groupResult.errorCode()));
                }
            });
    }

    /**
     * GroupCoordinatorService#leaveGroup on the broker {@code nodeId}, with the request
     * normalized by KafkaApis.
     */
    public void leaveGroup(
        int nodeId,
        short version,
        String clientId,
        LeaveGroupRequestData request,
        Consumer<LeaveGroupResponseData> respond
    ) {
        RequestContext context = context(ApiKeys.LEAVE_GROUP, version, clientId);
        scheduleWrite(nodeId, "classic-group-leave", ctx -> ctx.shard.classicGroupLeave(context, request), ctx -> { },
            (response, exception) -> {
                if (exception != null) {
                    maybeInternalError("classic-group-leave " + request, exception);
                    respond.accept(handleOperationException(
                        "classic-group-leave",
                        request,
                        exception,
                        (err, message) -> {
                            if (err == Errors.UNKNOWN_MEMBER_ID) {
                                // The group was not found.
                                return new LeaveGroupResponseData().setMembers(request.members().stream()
                                    .map(member -> new LeaveGroupResponseData.MemberResponse()
                                        .setMemberId(member.memberId())
                                        .setGroupInstanceId(member.groupInstanceId())
                                        .setErrorCode(Errors.UNKNOWN_MEMBER_ID.code()))
                                    .toList());
                            }
                            return new LeaveGroupResponseData().setErrorCode(err.code());
                        },
                        LOG
                    ));
                } else {
                    respond.accept(response);
                }
            });
    }

    /**
     * The shard completes the response futures of a classic group in its own loops, e.g. for
     * all the members when the join phase completes. The broker sends the response from the
     * request handler thread, so the next request of the connection cannot run inside the loop.
     */
    private <T> void respondLater(CompletableFuture<T> responseFuture, String description, Consumer<T> respond) {
        responseFuture.thenAccept(response -> hooks.schedule(0, description, () -> respond.accept(response)));
    }

    /**
     * A batch that is too large is a known limit, reported by its own hook, not an unexpected
     * error.
     */
    private void maybeInternalError(String description, Throwable exception) {
        if (exception instanceof RecordTooLargeException) return;
        if (ApiError.fromThrowable(exception).error() == Errors.UNKNOWN_SERVER_ERROR) {
            hooks.onInternalError(description, exception);
        }
    }

    /**
     * KafkaApis#handleOffsetCommitRequest and GroupCoordinatorService#commitOffsets on the broker
     * {@code nodeId}. The topics and the partitions that the brokers do not know fail with
     * UNKNOWN_TOPIC_ID or UNKNOWN_TOPIC_OR_PARTITION; the others go to the coordinator.
     */
    public void commitOffsets(
        int nodeId,
        short version,
        String clientId,
        OffsetCommitRequestData request,
        BiConsumer<OffsetCommitRequestData, OffsetCommitResponseData> respond
    ) {
        boolean useTopicIds = OffsetCommitResponse.useTopicIds(version);
        OffsetCommitResponse.Builder unknown = OffsetCommitResponse.newBuilder(useTopicIds);
        OffsetCommitRequestData known = request.duplicate().setTopics(new ArrayList<>());
        for (OffsetCommitRequestData.OffsetCommitRequestTopic topic : request.topics()) {
            // Requests with topic ids do not carry the names: the broker takes the name of the
            // live topic with the id.
            if (useTopicIds) topic.setName(cluster.topicName(topic.topicId()).orElse(""));
            if (useTopicIds && topic.name().isEmpty()) {
                unknown.addPartitions(topic.topicId(), topic.name(), topic.partitions(),
                    OffsetCommitRequestData.OffsetCommitRequestPartition::partitionIndex, Errors.UNKNOWN_TOPIC_ID);
                continue;
            }
            if (!useTopicIds) topic.setTopicId(cluster.topicId(topic.name()).orElse(Uuid.ZERO_UUID));
            if (topic.topicId().equals(Uuid.ZERO_UUID)) {
                unknown.addPartitions(Uuid.ZERO_UUID, topic.name(), topic.partitions(),
                    OffsetCommitRequestData.OffsetCommitRequestPartition::partitionIndex, Errors.UNKNOWN_TOPIC_OR_PARTITION);
                continue;
            }
            OffsetCommitRequestData.OffsetCommitRequestTopic knownTopic = new OffsetCommitRequestData.OffsetCommitRequestTopic()
                .setTopicId(topic.topicId())
                .setName(topic.name());
            for (OffsetCommitRequestData.OffsetCommitRequestPartition partition : topic.partitions()) {
                if (cluster.exists(topic.name(), partition.partitionIndex())) {
                    knownTopic.partitions().add(partition);
                } else {
                    unknown.addPartition(topic.topicId(), topic.name(), partition.partitionIndex(), Errors.UNKNOWN_TOPIC_OR_PARTITION);
                }
            }
            if (!knownTopic.partitions().isEmpty()) known.topics().add(knownTopic);
        }
        if (known.topics().isEmpty()) {
            respond.accept(request, unknown.build().data());
            return;
        }
        Consumer<OffsetCommitResponseData> respondWithUnknown = response -> respond.accept(request, unknown.merge(response).build().data());
        RequestContext context = context(ApiKeys.OFFSET_COMMIT, version, clientId);
        scheduleWrite(nodeId, "commit-offset", ctx -> {
            CoordinatorResult<OffsetCommitResponseData, CoordinatorRecord> result = ctx.shard.commitOffset(context, known);
            hooks.onOffsetCommit(known, result.response(), consumerGroup(ctx, known.groupId()));
            return result;
        }, ctx -> { }, (response, exception) -> {
            if (exception != null) {
                maybeInternalError("commit-offset " + known, exception);
                respondWithUnknown.accept(handleOperationException(
                    "commit-offset",
                    known,
                    exception,
                    (err, __) -> OffsetCommitRequest.getErrorResponse(known, err),
                    LOG
                ));
            } else {
                respondWithUnknown.accept(response);
            }
        });
    }

    /**
     * KafkaApis#fetchOffsetsForGroup and GroupCoordinatorService#fetchOffsets for one group on
     * the broker {@code nodeId}. The topic ids that the brokers do not know fail with
     * UNKNOWN_TOPIC_ID.
     */
    public void fetchOffsets(
        int nodeId,
        short version,
        OffsetFetchRequestData.OffsetFetchRequestGroup fetchRequest,
        boolean requireStable,
        Consumer<OffsetFetchResponseData.OffsetFetchResponseGroup> respond
    ) {
        boolean useTopicIds = OffsetFetchRequest.useTopicIds(version);
        List<OffsetFetchResponseData.OffsetFetchResponseTopics> unknownTopics = new ArrayList<>();
        OffsetFetchRequestData.OffsetFetchRequestGroup knownRequest = fetchRequest;
        if (fetchRequest.topics() != null) {
            List<OffsetFetchRequestData.OffsetFetchRequestTopics> knownTopics = new ArrayList<>();
            for (OffsetFetchRequestData.OffsetFetchRequestTopics topic : fetchRequest.topics()) {
                if (useTopicIds && !topic.topicId().equals(Uuid.ZERO_UUID)) topic.setName(cluster.topicName(topic.topicId()).orElse(""));
                if (useTopicIds && topic.name().isEmpty()) {
                    OffsetFetchResponseData.OffsetFetchResponseTopics topicResponse = new OffsetFetchResponseData.OffsetFetchResponseTopics()
                        .setTopicId(topic.topicId())
                        .setName(topic.name());
                    topic.partitionIndexes().forEach(partitionIndex -> topicResponse.partitions().add(
                        new OffsetFetchResponseData.OffsetFetchResponsePartitions()
                            .setPartitionIndex(partitionIndex)
                            .setCommittedOffset(-1)
                            .setErrorCode(Errors.UNKNOWN_TOPIC_ID.code())));
                    unknownTopics.add(topicResponse);
                } else {
                    knownTopics.add(topic);
                }
            }
            knownRequest = fetchRequest.duplicate().setTopics(knownTopics);
        }
        OffsetFetchRequestData.OffsetFetchRequestGroup request = knownRequest;
        Consumer<OffsetFetchResponseData.OffsetFetchResponseGroup> complete = response -> {
            if (response.errorCode() != Errors.NONE.code()) {
                respond.accept(response);
            } else {
                List<OffsetFetchResponseData.OffsetFetchResponseTopics> topics = new ArrayList<>(response.topics());
                topics.addAll(unknownTopics);
                respond.accept(response.setTopics(topics));
            }
        };
        if (requireStable) {
            // A write operation without records: it waits for the pending writes.
            scheduleWrite(nodeId, "fetch-offsets", ctx -> new CoordinatorResult<>(List.of(), ctx.shard.fetchOffsets(request, Long.MAX_VALUE)),
                ctx -> { }, (response, exception) -> {
                    if (exception != null) {
                        complete.accept(handleOffsetFetchException(request, version, exception));
                    } else {
                        complete.accept(response);
                    }
                });
        } else {
            scheduleRead(nodeId, "fetch-offsets", ctx -> ctx.shard.fetchOffsets(request, ctx.lastCommittedOffset), (response, exception) -> {
                if (exception != null) {
                    complete.accept(OffsetFetchResponse.groupError(request, Errors.forException(exception), version));
                } else {
                    complete.accept(response);
                }
            });
        }
    }

    /**
     * GroupCoordinatorService#handleOffsetFetchException.
     */
    private OffsetFetchResponseData.OffsetFetchResponseGroup handleOffsetFetchException(
        OffsetFetchRequestData.OffsetFetchRequestGroup request,
        short version,
        Throwable exception
    ) {
        Errors error = ApiError.fromThrowable(exception).error();
        if (error == Errors.UNKNOWN_TOPIC_OR_PARTITION || error == Errors.NOT_ENOUGH_REPLICAS || error == Errors.REQUEST_TIMED_OUT) {
            return OffsetFetchResponse.groupError(request, Errors.NOT_COORDINATOR, version);
        }
        maybeInternalError("fetch-offsets " + request, exception);
        return handleOperationException(
            "fetch-offsets",
            request,
            exception,
            (err, __) -> OffsetFetchResponse.groupError(request, err, version),
            LOG
        );
    }
}
