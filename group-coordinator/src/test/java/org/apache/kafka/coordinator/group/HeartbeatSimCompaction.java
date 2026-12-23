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

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.ListGroupsResponseData;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.group.classic.ClassicGroup;
import org.apache.kafka.coordinator.group.classic.ClassicGroupMember;
import org.apache.kafka.coordinator.group.classic.ClassicGroupState;
import org.apache.kafka.coordinator.group.generated.GroupMetadataKey;
import org.apache.kafka.coordinator.group.modern.Assignment;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroup;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroupMember;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * The compacted {@code __consumer_offsets} partition of the heartbeat simulation and the checks of
 * the loads that read it.
 * <p>
 * The coordinator writes to a {@link HeartbeatSimUnifiedLog} that the {@link HeartbeatSimLogCleaner}
 * cleans on the simulation clock, and to a reference log that is never cleaned. Both get the same
 * appends, high watermark and truncations; the coordinator reads the compacted one.
 * <ul>
 *   <li>The cleaner thread ({@code LogCleaner.CleanerThread}): when the log needs no cleaning, it
 *       checks again after {@code log.cleaner.backoff.ms}. A cleaning takes steps on the clock:
 *       the offset map, then one step per segment group.</li>
 *   <li>A failover load reads the log at the end of its load duration. In some runs, the cleaner
 *       wakes up during the load and swaps segments between its fetches.</li>
 *   <li>Loads that do not change the coordinator run on their own schedule: each reads the
 *       compacted log into a new shard, fetch by fetch.</li>
 * </ul>
 * After a load, the state of the loaded shard must be the state that a replay of the reference
 * log up to the same offset gives ({@code compacted-load-differs}), and that state must be the one
 * of the leader at that offset ({@code loaded-state-differs-from-leader}). A load is outside the
 * contract of {@code delete.retention.ms} when a cleaning removed a tombstone that the load had
 * not read yet: its differences are explained.
 */
final class HeartbeatSimCompaction {

    /** What the driver needs from the simulation. */
    interface Env {
        void schedule(long delayMs, String description, Runnable action);

        long now();

        void trace(String line);

        void count(String stat, int amount);

        default void count(String stat) {
            count(stat, 1);
        }

        void violation(String kind, String detail);

        /** An error that the coordinator would log as unexpected, classified as the simulation does. */
        void internalError(String description, Throwable error);
    }

    /** The parameters of the log and the cleaner of one run. */
    record Params(
        HeartbeatSimUnifiedLog.Config log,
        int offsetMapSlots,
        long backoffMs,
        long maxStepDelayMs,
        double cleanDuringLoad,
        long checkLoadIntervalMs,
        long maxCheckLoadMs,
        double loadWithCleaning
    ) {
        static Params random(Random rng) {
            int segmentBytes = 1024 + rng.nextInt(7 * 1024);
            double minCleanableRatio = List.of(0.01, 0.1, 0.5).get(rng.nextInt(3));
            long minCompactionLagMs = rng.nextBoolean() ? 0 : 500 + rng.nextInt(4500);
            long maxCompactionLagMs = rng.nextBoolean() ? Long.MAX_VALUE : 2000 + rng.nextInt(18_000);
            // delete.retention.ms bounds the time a load has to read the log: most runs keep it
            // above the longest load and cleaning, as 24 hours does in production; the others
            // explore shorter ones.
            long deleteRetentionMs = rng.nextInt(5) == 0 ? rng.nextInt(5000) : 8000 + rng.nextInt(12_000);
            int offsetMapSlots = 4 + (int) Math.pow(400, rng.nextDouble());
            long backoffMs = 100 + rng.nextInt(1900);
            long maxStepDelayMs = rng.nextInt(300);
            double cleanDuringLoad = rng.nextBoolean() ? 0 : 0.5 + rng.nextDouble() / 2;
            long checkLoadIntervalMs = 3000 + rng.nextInt(9000);
            long maxCheckLoadMs = rng.nextInt(2000);
            double loadWithCleaning = rng.nextBoolean() ? 0 : 0.2 + 0.8 * rng.nextDouble();
            return new Params(
                new HeartbeatSimUnifiedLog.Config(segmentBytes, Long.MAX_VALUE, minCleanableRatio, minCompactionLagMs,
                    maxCompactionLagMs, deleteRetentionMs),
                offsetMapSlots,
                backoffMs,
                maxStepDelayMs,
                cleanDuringLoad,
                checkLoadIntervalMs,
                maxCheckLoadMs,
                loadWithCleaning
            );
        }

        @Override
        public String toString() {
            return "segment.bytes=" + log.segmentBytes() + " min.cleanable.dirty.ratio=" + log.minCleanableRatio() +
                " min.compaction.lag.ms=" + log.minCompactionLagMs() +
                " max.compaction.lag.ms=" + (log.maxCompactionLagMs() == Long.MAX_VALUE ? "max" : log.maxCompactionLagMs()) +
                " delete.retention.ms=" + log.deleteRetentionMs() + " offsetMapSlots=" + offsetMapSlots +
                " backoff=" + backoffMs + " step<=" + maxStepDelayMs + " cleanDuringLoad=" + String.format("%.2f", cleanDuringLoad) +
                " checkLoadEvery=" + checkLoadIntervalMs + " checkLoad<=" + maxCheckLoadMs +
                " checkLoadWithCleaning=" + String.format("%.2f", loadWithCleaning);
        }
    }

    /** A load in progress, with what the cleaner did during it. */
    private static final class Load {
        final String name;
        final HeartbeatSimCoordinator.Loader loader;
        final long startMs;
        // The cleaner swaps segments between the fetches of the load.
        final boolean cleanBetweenFetches;
        final Map<Long, Throwable> replayErrors = new TreeMap<>();
        int cleaningSteps;
        boolean mixedView;
        long tombstoneRemovedAhead = -1;
        boolean cancelled;

        Load(String name, HeartbeatSimCoordinator.Loader loader, long startMs, boolean cleanBetweenFetches) {
            this.name = name;
            this.loader = loader;
            this.startMs = startMs;
            this.cleanBetweenFetches = cleanBetweenFetches;
        }
    }

    private final Env env;
    private final Random rng;
    private final Params params;
    private final boolean cleaning;
    private final boolean checkLoads;
    // The topics, live or deleted, whose partitions and offsets the state compares.
    private final HeartbeatSimCluster cluster;
    private final HeartbeatSimUnifiedLog compacted;
    private final HeartbeatSimLogCleaner cleaner;
    private final HeartbeatSimUnifiedLog reference;
    private final HeartbeatSimLog log;
    private HeartbeatSimCoordinator coordinator;

    private final List<Load> loads = new ArrayList<>();
    private long cleanerChain;
    private Load failoverLoad;
    private int checkLoadCount;
    private HeartbeatSimCoordinator.Loader referenceLoader;
    private final Map<Long, Throwable> referenceErrors = new TreeMap<>();
    private final Set<String> classicWritesLost = new TreeSet<>();
    // The classic groups whose JoinGroup write timed out while its batch stays in the log.
    private final Set<String> classicJoinsTimedOut = new TreeSet<>();
    // The groups whose conversion the leader kept in memory after the write of the conversion failed.
    private final Set<String> conversionsKept = new TreeSet<>();
    private final Set<String> groupsRemovedWithoutRecords = new TreeSet<>();
    // The replay errors that failed the last failover load, reported by this driver.
    private final Set<Throwable> failedLoadErrors = Collections.newSetFromMap(new IdentityHashMap<>());
    private long outsideContractSinceMs = -1;

    /**
     * @param rng          The generator of the parameters and of the schedule of the cleaner.
     * @param cleaning     Whether the cleaner runs.
     * @param checkLoads   Whether the loads that check the log run.
     */
    HeartbeatSimCompaction(Env env, Random rng, boolean cleaning, boolean checkLoads, HeartbeatSimCluster cluster) {
        this.env = env;
        this.rng = rng;
        this.params = Params.random(rng);
        this.cleaning = cleaning;
        this.checkLoads = checkLoads;
        this.cluster = cluster;
        this.compacted = new HeartbeatSimUnifiedLog(params.log());
        this.cleaner = new HeartbeatSimLogCleaner(compacted, params.offsetMapSlots());
        this.reference = new HeartbeatSimUnifiedLog(new HeartbeatSimUnifiedLog.Config(
            Integer.MAX_VALUE, Long.MAX_VALUE, 0.5, 0, Long.MAX_VALUE, 0));
        // Without cleaning and checks, the coordinator writes to the simple log, as without this driver.
        this.log = cleaning || checkLoads ? new TeeLog() : new HeartbeatSimListLog();
    }

    Params params() {
        return params;
    }

    /**
     * Whether a failover load read the log while a cleaning removed a tombstone it had not read:
     * the coordinator then runs with a state that compaction does not guarantee.
     */
    boolean outsideContract() {
        return outsideContractSinceMs >= 0;
    }

    /** The log that the coordinator writes to and loads from. */
    HeartbeatSimLog log() {
        return log;
    }

    HeartbeatSimUnifiedLog compactedLog() {
        return compacted;
    }

    HeartbeatSimLogCleaner cleaner() {
        return cleaner;
    }

    /** The coordinator that writes to the log. */
    void attach(HeartbeatSimCoordinator coordinator) {
        this.coordinator = coordinator;
    }

    /** Starts the cleaner and the loads that check the log. */
    void start() {
        if (cleaning) {
            env.trace("compaction: " + params);
            scheduleCleanerTick(rng.nextInt((int) params.backoffMs()));
        }
        if (checkLoads) {
            env.schedule(rng.nextInt((int) params.checkLoadIntervalMs()), "check load", this::scheduleCheckLoad);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // The cleaner.
    // ---------------------------------------------------------------------------------------------

    /**
     * A check of the cleaner thread. The checks after the backoff form one chain: a cleaning
     * replaces the pending check, and checks again when it is done. A load may also wake the
     * cleaner up: if there is nothing to clean, the chain goes on as it was.
     */
    private void cleanerTick(long chain) {
        if (chain >= 0 && chain != cleanerChain) return;
        if (cleaner.inProgress().isPresent()) return;
        Optional<HeartbeatSimLogCleaner.Cleaning> started = cleaner.startCleaning(env.now());
        if (started.isEmpty()) {
            if (chain >= 0) scheduleCleanerTick(params.backoffMs());
            return;
        }
        cleanerChain++;
        if (TRACE_LOG) traceLog();
        HeartbeatSimLogCleaner.Cleaning c = started.get();
        onCleaningStarted(c);
        env.schedule(stepDelay(), "cleaning step", () -> cleaningStep(c));
        // A load that starts with the cleaning and fetches at the pace of its steps.
        if (checkLoads && rng.nextDouble() < params.loadWithCleaning()) startCheckLoad(true);
    }

    private void onCleaningStarted(HeartbeatSimLogCleaner.Cleaning c) {
        env.count("compaction:cleaning");
        if (c.offsetMapFull) env.count("compaction:offset-map-full");
        loads.forEach(load -> load.cleaningSteps++);
        if (!loads.isEmpty()) env.count("compaction:cleaning-during-load");
        env.trace("cleaning starts: dirty section [" + c.firstDirtyOffset + ", " + c.firstUncleanableOffset + "), end offset " +
            c.endOffset + (c.offsetMapFull ? " (offset map full)" : "") + ", " + c.groups() + " segment groups; log end " +
            compacted.logEndOffset() + ", high watermark " + compacted.highWatermark());
    }

    private void scheduleCleanerTick(long delayMs) {
        long chain = cleanerChain;
        env.schedule(delayMs, "log cleaner", () -> cleanerTick(chain));
    }

    private void cleaningStep(HeartbeatSimLogCleaner.Cleaning c) {
        if (c.hasNextGroup()) {
            swapNextGroup(c);
            env.schedule(stepDelay(), "cleaning step", () -> cleaningStep(c));
        } else {
            c.done();
            if (c.aborted()) {
                env.count("compaction:cleaning-aborted");
                env.trace("cleaning aborted");
            } else {
                env.trace("cleaning done: cleaner checkpoint " + cleaner.checkpoint() + ", removed " + c.recordsRemoved() +
                    " records (" + c.tombstonesRemoved() + " tombstones) and " + c.batchesRemoved() + " batches");
            }
            env.count("compaction:records-removed", c.recordsRemoved());
            env.count("compaction:tombstones-removed", c.tombstonesRemoved());
            // The cleaner thread looks for the next log to clean right away.
            scheduleCleanerTick(0);
        }
    }

    /** Cleans the next segment group of the cleaning and swaps it into the log. */
    private void swapNextGroup(HeartbeatSimLogCleaner.Cleaning c) {
        List<Long> segments = c.nextGroupBaseOffsets();
        List<Long> removedTombstones = c.cleanNextGroup();
        loads.forEach(load -> onSwap(load, segments, removedTombstones));
        env.trace("cleaning swaps segments " + segments + (removedTombstones.isEmpty() ? "" : ", tombstones removed at " +
            removedTombstones) + loads.stream().map(l -> "; " + l.name + " at " + l.loader.currentOffset())
            .collect(Collectors.joining()));
    }

    /** What a load in progress sees of a swap. */
    private void onSwap(Load load, List<Long> segments, List<Long> removedTombstones) {
        load.cleaningSteps++;
        long position = load.loader.currentOffset();
        // The load read part of the log before the swap and reads the swapped segments after it.
        if (position > compacted.logStartOffset() && segments.get(segments.size() - 1) >= position) load.mixedView = true;
        if (load.tombstoneRemovedAhead < 0) {
            removedTombstones.stream().filter(offset -> offset >= position).findFirst()
                .ifPresent(offset -> load.tombstoneRemovedAhead = offset);
        }
    }

    private long stepDelay() {
        return params.maxStepDelayMs() == 0 ? 0 : rng.nextInt((int) params.maxStepDelayMs() + 1);
    }

    // ---------------------------------------------------------------------------------------------
    // Loads.
    // ---------------------------------------------------------------------------------------------

    /**
     * A load by a coordinator starts. In some runs, the cleaner swaps segments between its fetches.
     */
    void onLoadStarted(HeartbeatSimCoordinator.Loader loader) {
        if (!cleaning && !checkLoads) return;
        if (failoverLoad != null) loads.remove(failoverLoad);
        boolean cleanBetweenFetches = cleaning && rng.nextDouble() < params.cleanDuringLoad();
        failoverLoad = new Load("failover load", loader, env.now(), cleanBetweenFetches);
        loads.add(failoverLoad);
    }

    /**
     * A failover load fetched and fetches again: the cleaner thread, which runs at its own pace,
     * may start a cleaning and swap a segment group in between.
     */
    void onLoadFetch(HeartbeatSimCoordinator.Loader loader) {
        Load load = failoverLoad;
        if (load == null || load.loader != loader || !load.cleanBetweenFetches) return;
        if (cleaner.inProgress().isEmpty()) cleanerTick(-1);
        cleaner.inProgress().filter(c -> c.hasNextGroup() && rng.nextBoolean()).ifPresent(this::swapNextGroup);
    }

    /**
     * A classic group whose write failed: its state in memory is ahead of its records until it
     * writes again, as {@code GroupMetadataManager#completeClassicGroupJoin} accepts for an empty
     * group ("the previous generation written to the log will become active again").
     */
    void onAppendFailed(List<CoordinatorRecord> records) {
        for (CoordinatorRecord record : records) {
            if (record.key() instanceof GroupMetadataKey key) classicWritesLost.add(key.group());
        }
    }

    /**
     * A JoinGroup write of the classic group timed out, but its batch stays in the log and gets
     * committed later. The replacement of a static member in a stable group is reverted in memory
     * when its write fails ({@code GroupMetadataManager#updateStaticMemberThenRebalanceOrCompleteJoin}),
     * so the leader and its log disagree on the member id until the group writes again.
     */
    void onClassicJoinTimedOut(String groupId) {
        classicJoinsTimedOut.add(groupId);
    }

    /**
     * The write of a conversion of the group failed but the leader kept the conversion in memory
     * (failed-write-keeps-conversion): the leader and its log disagree on the group until the
     * next leader loads the log.
     */
    void onFailedWriteKeptConversion(String groupId) {
        conversionsKept.add(groupId);
    }

    /**
     * The coordinator removed a group from its state without writing the tombstones: the log
     * still has the group until the next records of the group replace it.
     */
    void onGroupRemovedWithoutRecords(String groupId) {
        groupsRemovedWithoutRecords.add(groupId);
    }

    /** Whether the coordinator removed a group without its tombstones in this run. */
    boolean groupRemovedWithoutRecords() {
        return !groupsRemovedWithoutRecords.isEmpty();
    }

    /** A replay error of a failover load, which fails the load. */
    void onLoadReplayError(HeartbeatSimCoordinator.Loader loader, long offset, Throwable error) {
        if (failoverLoad != null && failoverLoad.loader == loader) failoverLoad.replayErrors.putIfAbsent(offset, error);
    }

    /**
     * Whether this driver reported the replay error that failed a load (the cause of the error of
     * the load).
     */
    boolean reportedLoadError(Throwable error) {
        return error != null && failedLoadErrors.contains(error.getCause());
    }

    /**
     * A failover load read the whole log, or failed: its state is checked before the coordinator
     * becomes active. The runtime compares it with the previous leader's ({@code load-mismatch}).
     */
    void onLoadCompleted(HeartbeatSimCoordinator.Loader loader, boolean failed) {
        Load load = failoverLoad;
        if (load == null || load.loader != loader) return;
        failoverLoad = null;
        loads.remove(load);
        env.count("load:failover");
        if (load.tombstoneRemovedAhead >= 0 && outsideContractSinceMs < 0) {
            env.count("load:failover-outside-delete-retention");
            outsideContractSinceMs = env.now();
            env.trace("the coordinator loaded a log whose tombstone at " + load.tombstoneRemovedAhead + " was removed before the " +
                "load read it: its state is outside the contract of delete.retention.ms from now on");
        }
        // The new leader's state comes from the log.
        classicWritesLost.clear();
        classicJoinsTimedOut.clear();
        conversionsKept.clear();
        failedLoadErrors.clear();
        if (failed) {
            checkFailedLoad(load);
        } else {
            check(load, null, Set.of());
        }
    }

    /**
     * A failover load that a replay error failed: the errors that the replay of the uncompacted
     * log does not have are reported by their kind.
     */
    private void checkFailedLoad(Load load) {
        long end = load.loader.failedBatchEnd();
        if (end < 0) return;
        env.count("load:failover-failed");
        referenceReplicaUpTo(end);
        String context = load.name + " of [" + compacted.logStartOffset() + ", " + compacted.logEndOffset() + ") failed in the " +
            "batch ending at " + end + " after " + load.loader.fetches() + " fetches, " + load.cleaningSteps + " cleaning steps during it";
        checkReplayErrors(load, context);
        load.replayErrors.forEach((offset, error) -> {
            if (!referenceErrors.containsKey(offset)) failedLoadErrors.add(error);
        });
    }

    /**
     * The delay of the next fetch: the fetches left are spread evenly before the deadline, one per
     * segment.
     */
    private long fetchDelay(HeartbeatSimCoordinator.Loader loader, long deadline) {
        long remaining = Math.max(0, deadline - env.now());
        int segmentsLeft = compacted.segments(loader.currentOffset(), Math.max(loader.currentOffset() + 1, compacted.logEndOffset())).size();
        return remaining / (segmentsLeft + 1);
    }

    private void scheduleCheckLoad() {
        env.schedule(params.checkLoadIntervalMs(), "check load", this::scheduleCheckLoad);
        startCheckLoad(false);
    }

    /**
     * Starts a load that checks the log, unless one is in progress. Its fetches are spread over a
     * random duration, or follow the pace of the steps of a cleaning.
     */
    private void startCheckLoad(boolean withCleaning) {
        if (loads.stream().anyMatch(load -> load != failoverLoad)) return;
        HeartbeatSimCoordinator.Context replica = coordinator.newReplica();
        Load[] holder = new Load[1];
        HeartbeatSimCoordinator.Loader loader = coordinator.new Loader(log, replica,
            (l, offset, error) -> holder[0].replayErrors.putIfAbsent(offset, error), true);
        Load load = new Load("check load " + (++checkLoadCount) + (withCleaning ? " with cleaning" : ""), loader, env.now(), false);
        holder[0] = load;
        loads.add(load);
        long deadline = withCleaning ? -1 : env.now() + (params.maxCheckLoadMs() == 0 ? 0 : rng.nextInt((int) params.maxCheckLoadMs()));
        checkLoadFetch(load, deadline);
    }

    /** A fetch of a load that checks the log; a negative deadline follows the pace of the cleaning steps. */
    private void checkLoadFetch(Load load, long deadline) {
        if (load.cancelled) return;
        if (!load.loader.done()) load.loader.fetch();
        if (!load.loader.done()) {
            long delay = deadline < 0 ? stepDelay() : fetchDelay(load.loader, deadline);
            env.schedule(delay, "check load fetch", () -> checkLoadFetch(load, deadline));
            return;
        }
        loads.remove(load);
        env.count("load:check");
        TreeMap<String, String> leader = coordinator.leaderAt(load.loader.currentOffset())
            .map(context -> summary(context, true))
            .orElse(null);
        check(load, leader, classicWritesLost);
    }

    /**
     * Checks the state that the load built: against a replay of the reference log up to the same
     * offset, and against the leader at that offset if known.
     */
    private void check(Load load, TreeMap<String, String> leader, Set<String> writesLost) {
        long offset = load.loader.currentOffset();
        String context = load.name + " of [" + compacted.logStartOffset() + ", " + offset + ") in " + load.loader.fetches() +
            " fetches, " + load.loader.records() + " records, started at " + (load.startMs) + " ms, " + load.cleaningSteps +
            " cleaning steps during it" + (load.tombstoneRemovedAhead >= 0 ? ", tombstone at " + load.tombstoneRemovedAhead +
            " removed before the load read it" : "");
        if (offset != compacted.logEndOffset()) {
            env.violation("load-ended-before-log-end", context + ": the load stopped at " + offset + " but the log ends at " +
                compacted.logEndOffset());
            return;
        }
        if (load.cleaningSteps > 0) env.count("load:with-cleaning-steps");
        if (load.mixedView) env.count("load:mixed-view");
        if (load.tombstoneRemovedAhead >= 0) env.count("load:tombstone-removed-ahead");
        HeartbeatSimCoordinator.Context expected = referenceReplicaAt(offset);
        String knownError = checkReplayErrors(load, context);
        checkAgainstUncompacted(load, expected, knownError, context);
        if (leader != null) checkAgainstLeader(expected, leader, writesLost, context);
    }

    /**
     * Reports the replay errors that the replay of the uncompacted log does not have: the
     * reference replica reports the others.
     *
     * @return The kind of the known issue that explains every error, or null.
     */
    private String checkReplayErrors(Load load, String context) {
        Map<String, List<String>> errorsByKind = new TreeMap<>();
        load.replayErrors.forEach((offset, error) -> {
            if (referenceErrors.containsKey(offset)) return;
            String kind = isPartialDeletion(error) ? "partial-deletion-on-load" :
                isStalePartitionEpoch(error) ? "stale-partition-epoch-on-load" : "compacted-load-replay-error";
            errorsByKind.computeIfAbsent(kind, k -> new ArrayList<>()).add(offset + " " + load.loader.failedRecord(offset) + ": " +
                firstLine(error));
        });
        boolean explained = load.tombstoneRemovedAhead >= 0;
        errorsByKind.forEach((kind, errors) -> report(explained, kind, context + ": " + errors.stream().limit(3).toList()));
        return errorsByKind.size() == 1 && !errorsByKind.containsKey("compacted-load-replay-error") ?
            errorsByKind.keySet().iterator().next() : null;
    }

    private void checkAgainstUncompacted(Load load, HeartbeatSimCoordinator.Context expected, String knownError, String context) {
        String diff = diff(summary(expected, false), summary(load.loader.context, false));
        boolean explained = load.tombstoneRemovedAhead >= 0;
        if (diff.isEmpty()) {
            env.count("load:same-as-uncompacted");
        } else if (!explained && knownError != null) {
            // The replay of a record threw before it changed the group.
            env.count("explained:compacted-load-differs:" + knownError);
        } else {
            report(explained, "compacted-load-differs", context + ": expected (uncompacted) vs loaded (compacted):" + diff);
        }
    }

    private void checkAgainstLeader(HeartbeatSimCoordinator.Context expected, TreeMap<String, String> leader,
                                    Set<String> writesLost, String context) {
        TreeMap<String, String> replayed = withoutTransientClassicGroups(summary(expected, true), leader);
        String diff = diff(leader, replayed);
        if (diff.isEmpty()) {
            env.count("load:same-as-leader");
        } else if (outsideContract()) {
            // The leader loaded a state that compaction does not guarantee.
            env.count("explained:loaded-state-differs-from-leader:load-outside-delete-retention");
        } else if (onlyGroupsRemovedWithoutRecords(leader, replayed)) {
            env.count("explained:loaded-state-differs-from-leader:group-removed-without-tombstones");
        } else if (!classicJoinsTimedOut.isEmpty() &&
            diff(withoutClassicGroups(leader, classicJoinsTimedOut), withoutClassicGroups(replayed, classicJoinsTimedOut)).isEmpty()) {
            env.violation("static-replacement-reverted-after-timeout", context + ": the leader reverted the JoinGroup whose write " +
                "timed out, but its batch is in the log; leader vs replayed (uncompacted):" + diff);
        } else if (!writesLost.isEmpty() &&
            diff(withoutClassicGroups(leader, writesLost), withoutClassicGroups(replayed, writesLost)).isEmpty()) {
            env.count("explained:loaded-state-differs-from-leader:classic-write-failed");
        } else if (!conversionsKept.isEmpty() &&
            diff(withoutGroupsButOffsets(leader, conversionsKept), withoutGroupsButOffsets(replayed, conversionsKept)).isEmpty()) {
            env.count("explained:loaded-state-differs-from-leader:failed-write-keeps-conversion");
        } else {
            env.violation("loaded-state-differs-from-leader", context + ": leader vs replayed (uncompacted):" + diff);
        }
    }

    private void report(boolean explained, String kind, String detail) {
        if (explained && STRICT_LOADS) {
            env.violation("explained-" + kind, detail);
            traceLog();
        } else if (explained) {
            env.count("explained:" + kind + ":tombstone-removed-during-load");
        } else {
            env.violation(kind, detail);
            traceLog();
        }
    }

    /**
     * Traces the compacted log, one line per segment: each batch with its offsets and delete
     * horizon, and each record with its key, {@code -} for a tombstone.
     */
    private void traceLog() {
        env.trace("compacted log, high watermark " + compacted.highWatermark() + ", cleaner checkpoint " + cleaner.checkpoint() + ":");
        for (HeartbeatSimUnifiedLog.Segment segment : compacted.segments()) {
            StringBuilder line = new StringBuilder("  segment " + segment.baseOffset + ":");
            for (HeartbeatSimUnifiedLog.Batch batch : segment.batches) {
                RecordBatch header = batch.header();
                line.append(" [").append(batch.baseOffset()).append("-").append(batch.lastOffset());
                header.deleteHorizonMs().ifPresent(horizon -> line.append(" h=").append(horizon));
                line.append(":");
                for (Record record : header) {
                    line.append(" ").append(record.offset()).append(describeKey(record)).append(record.hasValue() ? "" : "-");
                }
                line.append("]");
            }
            env.trace(line.toString());
        }
    }

    private final GroupCoordinatorRecordSerde serde = new GroupCoordinatorRecordSerde();

    /** Traces the log at the start of every cleaning, to reproduce a seed. */
    private static final boolean TRACE_LOG = Boolean.getBoolean("heartbeat.sim.traceLog");

    /** Reports the loads outside the contract of delete.retention.ms as violations, to review them. */
    private static final boolean STRICT_LOADS = Boolean.getBoolean("heartbeat.sim.strictLoads");

    private String describeKey(Record record) {
        try {
            ApiMessage key = serde.deserialize(record.key(), null).key();
            String type = key.getClass().getSimpleName().replace("ConsumerGroup", "CG").replace("Key", "");
            String fields = key.toString().replaceAll("^[A-Za-z]+\\(", "").replaceAll("\\)$", "")
                .replaceAll("groupId='[^']*'(, )?", "").replaceAll("[a-zA-Z]+=", "").replace("'", "");
            return type + (fields.isEmpty() ? "" : "(" + fields.replaceAll("([A-Za-z0-9_]{6})[A-Za-z0-9_-]{8,}", "$1") + ")");
        } catch (RuntimeException e) {
            return "?";
        }
    }

    /**
     * A replica that replayed the reference log up to the offset. It goes on from where it was,
     * unless the log was truncated below it.
     */
    private HeartbeatSimCoordinator.Context referenceReplicaAt(long offset) {
        referenceReplicaUpTo(offset);
        if (referenceLoader.currentOffset() != offset) {
            throw new IllegalStateException("The reference replica is at " + referenceLoader.currentOffset() + ", not at " + offset);
        }
        return referenceLoader.context;
    }

    /** Replays the reference log up to the offset at least, unless the replica is past it already. */
    private void referenceReplicaUpTo(long offset) {
        if (referenceLoader == null || referenceLoader.currentOffset() > offset) {
            referenceErrors.clear();
            referenceLoader = coordinator.new Loader(reference, coordinator.newReplica(), (l, o, error) -> {
                referenceErrors.put(o, error);
                env.internalError("replay of offset " + o + " of the uncompacted log", error);
            }, true);
        }
        while (!referenceLoader.done() && referenceLoader.currentOffset() < offset) referenceLoader.fetch();
    }

    // ---------------------------------------------------------------------------------------------
    // State.
    // ---------------------------------------------------------------------------------------------

    /**
     * The state of the groups and of the committed offsets, one line per item. With
     * {@code persistedOnly}, the state of a classic group is limited to what its records hold
     * while it is stable or empty: the leader keeps more in memory.
     */
    TreeMap<String, String> summary(HeartbeatSimCoordinator.Context context, boolean persistedOnly) {
        TreeMap<String, String> state = new TreeMap<>();
        GroupMetadataManager groups = context.groupMetadataManager;
        Set<String> groupIds = new TreeSet<>();
        groupIds.add(HeartbeatSimulation.GROUP_ID);
        for (ListGroupsResponseData.ListedGroup listed : groups.listGroups(Set.of(), Set.of(), Long.MAX_VALUE)) {
            groupIds.add(listed.groupId());
        }
        for (String groupId : groupIds) {
            Group group;
            try {
                group = groups.group(groupId);
            } catch (Exception e) {
                group = null;
            }
            String prefix = groupId + " ";
            if (group instanceof ConsumerGroup consumerGroup) {
                state.put(prefix + "type", "consumer");
                state.put(prefix + "epochs", "group " + consumerGroup.groupEpoch() + ", assignment " + consumerGroup.assignmentEpoch() +
                    ", state " + consumerGroup.state());
                consumerGroup.members().forEach((memberId, member) -> state.put(prefix + "member " + memberId, describe(member)));
                consumerGroup.targetAssignment().forEach((memberId, assignment) ->
                    state.put(prefix + "target " + memberId, describe(assignment)));
                state.put(prefix + "static members", new TreeMap<>(consumerGroup.staticMembers()).toString());
                state.put(prefix + "partition epochs", partitionEpochs(consumerGroup));
                state.put(prefix + "subscribed topics", new TreeMap<>(consumerGroup.subscribedTopicNames()).entrySet().stream()
                    .map(e -> e.getKey() + "=" + e.getValue()).toList().toString());
                state.put(prefix + "classic protocols", new TreeMap<>(consumerGroup.classicMembersSupportedProtocols()).toString());
            } else if (group instanceof ClassicGroup classicGroup) {
                state.put(prefix + "type", "classic");
                boolean stable = classicGroup.isInState(ClassicGroupState.STABLE);
                boolean empty = classicGroup.isInState(ClassicGroupState.EMPTY);
                if (!persistedOnly) {
                    state.put(prefix + "generation", classicGroup.generationId() + " " + classicGroup.protocolType().orElse("-") + " " +
                        classicGroup.protocolName().orElse("-") + " leader " + classicGroup.leaderOrNull() + " state " +
                        classicGroup.currentState());
                    for (ClassicGroupMember member : classicGroup.allMembers()) {
                        state.put(prefix + "member " + member.memberId(), describe(member));
                    }
                } else if (stable || empty) {
                    state.put(prefix + "generation", classicGroup.generationId() + " " + classicGroup.protocolName().orElse("-") +
                        " leader " + classicGroup.leaderOrNull());
                    for (ClassicGroupMember member : classicGroup.allMembers()) {
                        state.put(prefix + "member " + member.memberId(), member.groupInstanceId().orElse("-") + " assignment " +
                            Arrays.hashCode(member.assignment()));
                    }
                } else {
                    state.put(prefix + TRANSIENT, classicGroup.currentState().toString());
                }
            } else if (group != null) {
                state.put(prefix + "type", group.type().toString());
            }
            Map<String, Integer> maxPartitionCounts = new TreeMap<>();
            cluster.allTopicIds().forEach(id -> maxPartitionCounts.merge(cluster.nameOf(id), cluster.maxPartitionCount(id), Math::max));
            maxPartitionCounts.forEach((topic, partitions) -> {
                for (int partition = 0; partition < partitions; partition++) {
                    OffsetAndMetadata offset = context.offsetMetadataManager.offset(groupId, topic, partition);
                    if (offset != null) state.put(prefix + "offset " + topic + "-" + partition, describe(offset));
                }
            });
        }
        return state;
    }

    private String describe(ConsumerGroupMember member) {
        return "epoch " + member.memberEpoch() + " previous " + member.previousMemberEpoch() + " " + member.state() +
            " instance " + member.instanceId() + " rack " + member.rackId() + " rebalanceTimeout " + member.rebalanceTimeoutMs() +
            " client " + member.clientId() + " subscribed " + new TreeSet<>(member.subscribedTopicNames()) +
            " regex " + member.subscribedTopicRegex() + " assignor " + member.serverAssignorName().orElse("-") +
            " assigned " + partitionEpochs(member.assignedPartitions()) + " pending " + partitionEpochs(member.partitionsPendingRevocation()) +
            " classic " + member.classicMemberMetadata().map(Objects::toString).orElse("-");
    }

    private String describe(Assignment assignment) {
        return partitions(assignment.partitions());
    }

    private static String describe(ClassicGroupMember member) {
        List<String> protocols = new ArrayList<>();
        for (JoinGroupRequestData.JoinGroupRequestProtocol protocol : member.supportedProtocols()) {
            protocols.add(protocol.name() + ":" + Arrays.hashCode(protocol.metadata()));
        }
        return member.groupInstanceId().orElse("-") + " client " + member.clientId() + " rebalanceTimeout " +
            member.rebalanceTimeoutMs() + " sessionTimeout " + member.sessionTimeoutMs() + " " + member.protocolType() +
            " " + protocols + " assignment " + Arrays.hashCode(member.assignment());
    }

    private static String describe(OffsetAndMetadata offset) {
        return offset.committedOffset + " epoch " + offset.leaderEpoch + " metadata " + offset.metadata + " committed at " +
            offset.commitTimestampMs + " expires " + offset.expireTimestampMs;
    }

    private String partitions(Map<Uuid, Set<Integer>> partitions) {
        Set<String> names = new TreeSet<>();
        partitions.forEach((topicId, ids) -> ids.forEach(p -> names.add(cluster.nameOf(topicId) + "-" + p)));
        return names.toString();
    }

    /** The partitions with their assignment epochs. */
    private String partitionEpochs(Map<Uuid, Map<Integer, Integer>> partitions) {
        Set<String> names = new TreeSet<>();
        partitions.forEach((topicId, epochs) -> epochs.forEach((p, epoch) ->
            names.add(cluster.nameOf(topicId) + "-" + p + "@" + epoch)));
        return names.toString();
    }

    /** The epoch of every partition that the group knows of. */
    private String partitionEpochs(ConsumerGroup group) {
        Set<String> epochs = new TreeSet<>();
        cluster.allTopicIds().forEach(id -> {
            for (int partition = 0; partition < cluster.maxPartitionCount(id); partition++) {
                int epoch = group.currentPartitionEpoch(id, partition);
                if (epoch != -1) epochs.add(cluster.nameOf(id) + "/" + HeartbeatSimCluster.shortId(id) + "-" + partition + "@" + epoch);
            }
        });
        return epochs.toString();
    }

    private static final String TRANSIENT = "rebalancing";

    /**
     * The state without the classic groups that the leader has in a rebalance: their state in
     * memory is ahead of their records.
     */
    private static TreeMap<String, String> withoutTransientClassicGroups(TreeMap<String, String> state, TreeMap<String, String> leader) {
        TreeMap<String, String> filtered = new TreeMap<>(state);
        leader.forEach((key, value) -> {
            if (key.endsWith(" " + TRANSIENT)) {
                String prefix = key.substring(0, key.length() - TRANSIENT.length());
                filtered.keySet().removeIf(k -> k.startsWith(prefix + "generation") || k.startsWith(prefix + "member "));
                filtered.put(key, value);
            }
        });
        return filtered;
    }

    /**
     * Whether the only differences are groups that the leader removed without tombstones and
     * that the log still has as empty consumer groups.
     */
    private boolean onlyGroupsRemovedWithoutRecords(TreeMap<String, String> leader, TreeMap<String, String> replayed) {
        Set<String> groupIds = new TreeSet<>();
        Set<String> keys = new TreeSet<>(leader.keySet());
        keys.addAll(replayed.keySet());
        for (String key : keys) {
            if (Objects.equals(leader.get(key), replayed.get(key)) || key.contains(" offset ")) continue;
            groupIds.add(key.substring(0, key.indexOf(' ')));
        }
        return !groupIds.isEmpty() && groupIds.stream().allMatch(groupId -> groupsRemovedWithoutRecords.contains(groupId) &&
            !leader.containsKey(groupId + " type") && "consumer".equals(replayed.get(groupId + " type")) &&
            replayed.keySet().stream().noneMatch(k -> k.startsWith(groupId + " member ")));
    }

    /** The state without the generation and the members of the classic groups. */
    /** The state without the groups, apart from their committed offsets. */
    private static TreeMap<String, String> withoutGroupsButOffsets(TreeMap<String, String> state, Set<String> groupIds) {
        TreeMap<String, String> filtered = new TreeMap<>(state);
        for (String groupId : groupIds) {
            filtered.keySet().removeIf(k -> k.startsWith(groupId + " ") && !k.startsWith(groupId + " offset "));
        }
        return filtered;
    }

    private static TreeMap<String, String> withoutClassicGroups(TreeMap<String, String> state, Set<String> groupIds) {
        TreeMap<String, String> filtered = new TreeMap<>(state);
        for (String groupId : groupIds) {
            filtered.keySet().removeIf(k -> k.startsWith(groupId + " generation") || k.startsWith(groupId + " member ") ||
                k.startsWith(groupId + " " + TRANSIENT));
        }
        return filtered;
    }

    private static String diff(TreeMap<String, String> expected, TreeMap<String, String> actual) {
        StringBuilder out = new StringBuilder();
        int shown = 0;
        Set<String> keys = new TreeSet<>(expected.keySet());
        keys.addAll(actual.keySet());
        for (String key : keys) {
            String e = expected.get(key);
            String a = actual.get(key);
            if (Objects.equals(e, a)) continue;
            if (shown++ == 4) {
                out.append("\n    ...");
                break;
            }
            out.append("\n    ").append(key).append(":\n      expected ").append(e).append("\n      actual   ").append(a);
        }
        return out.toString();
    }

    private static final Pattern PARTIAL_DELETION = Pattern.compile("Received a tombstone record to delete " +
        "(member|group|target assignment of) .* but (did not receive ConsumerGroup(CurrentMemberAssignment|TargetAssignmentMetadata)Value " +
        "tombstone|the (group|target assignment|assignment) still has \\d+ members)\\.");

    /**
     * A tombstone of a deletion whose other tombstones compaction removed: the checks of the
     * replay of the member, group and target assignment metadata tombstones throw (KAFKA-21102,
     * fixed by 0cd986acbc after the base of this simulation).
     */
    private static boolean isPartialDeletion(Throwable error) {
        return error instanceof IllegalStateException && error.getMessage() != null && PARTIAL_DELETION.matcher(error.getMessage()).matches();
    }

    private static final Pattern STALE_PARTITION_EPOCH = Pattern.compile(
        "Cannot set the epoch of \\S+ to -?\\d+ because the partition is still owned at epoch -?\\d+");

    /**
     * A record that gives a member partitions at an epoch lower than the epoch at which the load
     * has them: {@code ConsumerGroup#addPartitionEpochs} throws. The load missed records that
     * compaction removed, so the partitions of a member are stale (KAFKA-19862 relaxed this for
     * higher epochs only).
     */
    private static boolean isStalePartitionEpoch(Throwable error) {
        return error instanceof IllegalStateException && error.getMessage() != null &&
            STALE_PARTITION_EPOCH.matcher(error.getMessage()).matches();
    }

    private static String firstLine(Throwable error) {
        return error.getClass().getSimpleName() + ": " + error.getMessage();
    }

    // ---------------------------------------------------------------------------------------------
    // The log of the coordinator.
    // ---------------------------------------------------------------------------------------------

    /**
     * The compacted log for the coordinator: the appends, the high watermark and the
     * truncations go to the reference log too.
     */
    private final class TeeLog implements HeartbeatSimLog {
        @Override
        public long append(MemoryRecords records) {
            for (RecordBatch batch : records.batches()) {
                for (Record record : batch) {
                    ApiMessage key = serde.deserialize(record.key(), null).key();
                    if (key instanceof GroupMetadataKey groupKey) {
                        classicWritesLost.remove(groupKey.group());
                        classicJoinsTimedOut.remove(groupKey.group());
                    }
                }
            }
            long baseOffset = compacted.append(records);
            long referenceOffset = reference.append(records);
            if (baseOffset != referenceOffset) {
                throw new IllegalStateException("The logs diverged: " + baseOffset + " vs " + referenceOffset);
            }
            return baseOffset;
        }

        @Override
        public long logStartOffset() {
            return compacted.logStartOffset();
        }

        @Override
        public long logEndOffset() {
            return compacted.logEndOffset();
        }

        @Override
        public long highWatermark() {
            return compacted.highWatermark();
        }

        @Override
        public void updateHighWatermark(long offset) {
            compacted.updateHighWatermark(offset);
            reference.updateHighWatermark(offset);
        }

        @Override
        public void truncateTo(long offset) {
            if (offset < compacted.logEndOffset()) {
                env.count("log:truncation");
                // The loads that check the log stop, as a loader stops when the partition moves.
                loads.removeIf(load -> {
                    if (load == failoverLoad) return false;
                    load.cancelled = true;
                    return true;
                });
                if (referenceLoader != null && referenceLoader.currentOffset() > offset) referenceLoader = null;
            }
            compacted.truncateTo(offset);
            reference.truncateTo(offset);
        }

        @Override
        public Records read(long startOffset, int maxBytes) {
            return compacted.read(startOffset, maxBytes);
        }
    }
}
