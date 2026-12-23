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
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroup;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroupMember;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Scripted scenarios of the coordinator's runtime and partition in the heartbeat simulation:
 * replication in offset order, batches shared by operations, batches above max.message.bytes,
 * loads from the serialized log and deposed leaders. The scenarios that fail on the current code
 * are disabled, with the issue as the reason.
 */
public class HeartbeatRuntimeTest {

    private static final TopicPartition P0 = new TopicPartition("t0", 0);
    private static final TopicPartition P1 = new TopicPartition("t0", 1);

    private HeartbeatSimulation simulation;
    private String testName;

    @BeforeAll
    public static void setUpLogging() {
        HeartbeatSimulation.setLogLevel(Level.OFF);
    }

    @AfterAll
    public static void resetLogging() {
        HeartbeatSimulation.resetLogLevel();
    }

    @BeforeEach
    public void setUp(TestInfo info) {
        testName = info.getDisplayName();
    }

    @AfterEach
    public void tearDown() {
        if (simulation != null) {
            simulation.shutdown();
            if (Boolean.getBoolean("heartbeat.sim.verbose")) {
                System.out.println("=== " + testName);
                simulation.trace().forEach(System.out::println);
                simulation.violations().forEach(System.out::println);
            }
        }
    }

    private HeartbeatSimulation simulation(Map<String, Integer> topics, Consumer<HeartbeatSimulation.Params> configure) {
        HeartbeatSimulation.Params params = HeartbeatSimulation.Params.scripted(topics);
        configure.accept(params);
        simulation = HeartbeatSimulation.scripted(params);
        return simulation;
    }

    private HeartbeatSimulation simulation(Map<String, Integer> topics) {
        return simulation(topics, params -> { });
    }

    private List<String> violations(String kind) {
        return simulation.violations().stream().filter(v -> v.contains("] " + kind + ":")).toList();
    }

    private boolean traced(long fromMs, long toMs, String... parts) {
        return simulation.trace().stream().anyMatch(line -> {
            long time = Long.parseLong(line.trim().split(" ")[0]);
            if (time < fromMs || time > toMs) return false;
            for (String part : parts) {
                if (!line.contains(part)) return false;
            }
            return true;
        });
    }

    private static Set<TopicPartition> union(HeartbeatSimulation.Driver... drivers) {
        Set<TopicPartition> all = new HashSet<>();
        for (HeartbeatSimulation.Driver d : drivers) all.addAll(d.consumer.assignedPartitions());
        return all;
    }

    /**
     * Two consumers share t0 (two partitions) and are stable after three seconds.
     */
    private HeartbeatSimulation.Driver[] twoStableConsumers(HeartbeatSimulation sim) {
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0"));
        sim.runUntil(3_000);
        assertEquals(1, c1.consumer.assignedPartitions().size());
        assertEquals(Set.of(P0, P1), union(c1, c2));
        return new HeartbeatSimulation.Driver[] {c1, c2};
    }

    /**
     * A follower lags for three seconds. The writes of that time stay uncommitted, even the ones
     * written last, and are committed together, in order, when the follower catches up.
     */
    @Test
    public void testHighWatermarkWaitsForLaggingFollower() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3_000);
        HeartbeatSimCoordinator coordinator = sim.coordinator();
        long committed = coordinator.highWatermark();
        assertEquals(coordinator.logEndOffset(), committed);

        sim.lagReplication(3_000);
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0"));
        sim.at(3_500, "C1 commits", () -> c1.commitSyncLater(Map.of(P0, 10L)));
        sim.runUntil(5_900);
        // C2's join and C1's commit are in the log, but the high watermark did not move.
        assertTrue(coordinator.logEndOffset() > committed);
        assertEquals(committed, coordinator.highWatermark());
        assertEquals(0, c2.consumer.memberEpoch());
        assertFalse(traced(3_000, 5_900, "C1 commit epoch"));

        sim.runUntil(6_100);
        long logEnd = coordinator.logEndOffset();
        assertTrue(coordinator.highWatermark() > committed);
        assertTrue(traced(6_000, 6_100, "C1 commit epoch", "t0-0=NONE"));

        sim.runUntil(12_000);
        assertTrue(coordinator.highWatermark() >= logEnd);
        assertEquals(Optional.of(10L), coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, P0));
        assertTrue(c1.consumer.isStable() && c2.consumer.isStable());
        assertEquals(Set.of(P0, P1), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The coordinator thread stalls while both consumers commit: their operations share a batch.
     * The append of the batch fails, so both commits fail and neither offset is applied; the
     * consumers commit again.
     */
    @Test
    public void testOperationsOfFailedBatchFailTogether() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver[] consumers = twoStableConsumers(sim);
        TopicPartition p1 = consumers[0].consumer.assignedPartitions().iterator().next();
        TopicPartition p2 = consumers[1].consumer.assignedPartitions().iterator().next();

        sim.stallCoordinator(300);
        consumers[0].commitSyncLater(Map.of(p1, 5L));
        consumers[1].commitSyncLater(Map.of(p2, 7L));
        sim.failAppend(operation -> operation.equals("C2 OFFSET_COMMIT"));
        sim.runUntil(3_310);
        assertTrue(traced(3_300, 3_310, "coordinator batch of [", "C1 OFFSET_COMMIT", "C2 OFFSET_COMMIT",
            "] fails with NotEnoughReplicasException"));
        assertTrue(traced(3_300, 3_310, "C1 commit epoch", "=COORDINATOR_NOT_AVAILABLE"));
        assertTrue(traced(3_300, 3_310, "C2 commit epoch", "=COORDINATOR_NOT_AVAILABLE"));
        HeartbeatSimCoordinator coordinator = sim.coordinator();
        assertEquals(Optional.empty(), coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, p1));
        assertEquals(Optional.empty(), coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, p2));

        sim.runUntil(8_000);
        assertEquals(Optional.of(5L), coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, p1));
        assertEquals(Optional.of(7L), coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, p2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * Classic consumers form a classic group, then a consumer of the consumer protocol joins: the
     * group is converted to a consumer group, whose records are written in one atomic batch.
     */
    private HeartbeatSimulation upgrade(int maxMessageBytes) {
        HeartbeatSimulation sim = simulation(Map.of("t0", 24), params -> {
            params.classicAssignors = List.of("range", "cooperative-sticky");
            params.maxMessageBytes = maxMessageBytes;
        });
        for (int i = 1; i <= 4; i++) sim.startClassic("C" + i, null, Set.of("t0"));
        sim.runUntil(15_000);
        assertTrue(sim.classicGroup().isPresent());
        sim.start("C5", null, Set.of("t0"));
        sim.runUntil(30_000);
        return sim;
    }

    /**
     * The batch of a conversion is larger than max.message.bytes, while every other write of the
     * group fits: the log rejects the batch, the conversion is reverted and the joining consumer
     * gets UNKNOWN_SERVER_ERROR, which is fatal for it. The classic group stays.
     */
    @Test
    public void testConversionLargerThanMaxMessageBytes() {
        HeartbeatSimulation measure = upgrade(HeartbeatSimCoordinator.DEFAULT_MAX_MESSAGE_BYTES);
        assertTrue(measure.group().isPresent());
        int conversion = measure.coordinator().maxBatchBytes(true);
        int others = measure.coordinator().maxBatchBytes(false);
        assertTrue(conversion > others, "conversion " + conversion + " others " + others);
        measure.shutdown();

        HeartbeatSimulation sim = upgrade((conversion + others) / 2);
        assertTrue(violations("conversion-too-large").size() >= 1, sim.violations().toString());
        assertTrue(traced(15_000, 30_000, "C5 HB epoch 0", "-> UNKNOWN_SERVER_ERROR"));
        assertTrue(sim.driver("C5").orElseThrow().consumer.isFatal());
        assertTrue(sim.classicGroup().isPresent());
        assertEquals(List.of(), sim.violations().stream().filter(v -> !v.contains("] conversion-too-large:")).toList());
    }

    /**
     * Four classic members and C5 of the consumer protocol form a consumer group, then
     * max.message.bytes is sized for the writes without conversion. C5 crashes; its session
     * expires while the coordinator thread stalls, after C1 sent a commit: the commit and the
     * downgrade of the session timeout run in one go. The downgrade does not fit in the batch of
     * the commit, which the runtime flushes first, and its own batch is too large. The coordinator
     * must keep the consumer group, as its log does.
     */
    @Test
    @Disabled("GroupMetadataManager#convertToClassicGroup applies the downgrade while it generates its records; " +
        "CoordinatorContext#append then flushes the batch of the commit, whose snapshot has the downgrade, so the revert of " +
        "the downgrade's failed batch keeps the classic group in memory while the log keeps the consumer group")
    public void testFailedDowngradeAfterFlushOfPreviousBatch() {
        HeartbeatSimulation sim = upgrade(HeartbeatSimCoordinator.DEFAULT_MAX_MESSAGE_BYTES);
        assertTrue(sim.group().isPresent());
        sim.coordinator().relativeMaxMessageBytes(1.0);
        HeartbeatSimulation.Driver c1 = sim.driver("C1").orElseThrow();
        TopicPartition partition = c1.consumer.assignedPartitions().iterator().next();
        sim.at(31_000, "crash C5", () -> sim.driver("C5").orElseThrow().consumer.crash());
        // The session of C5 expires between 36.5 and 37 seconds.
        sim.at(36_000, "stall", () -> sim.stallCoordinator(1_500));
        sim.at(36_100, "commit", () -> c1.commitSyncLater(Map.of(partition, 5L)));
        sim.runUntil(38_000);
        assertTrue(traced(37_500, 37_600, "coordinator batch of [Timeout(key=session-timeout-group-",
            "] fails with RecordTooLargeException"), String.join("\n", sim.trace()));
        assertTrue(sim.group().isPresent(), "the leader has " + sim.classicGroup());
        assertEquals(List.of(), violations("failed-write-keeps-conversion"));
    }

    /**
     * The new leader loads the log from its record batches, in fetches smaller than one batch:
     * it has the state that the previous leader had at the end of the log.
     */
    @Test
    public void testLoadFromSerializedLog() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2), params -> params.loadBufferSize = 300);
        HeartbeatSimulation.Driver[] consumers = twoStableConsumers(sim);
        consumers[0].commitSyncLater(Map.of(consumers[0].consumer.assignedPartitions().iterator().next(), 11L));
        consumers[1].commitSyncLater(Map.of(consumers[1].consumer.assignedPartitions().iterator().next(), 13L));
        sim.runUntil(5_000);
        HeartbeatSimCoordinator coordinator = sim.coordinator();
        ConsumerGroup before = sim.group().orElseThrow();
        Map<String, String> membersBefore = members(before);
        int epochBefore = before.groupEpoch();
        Optional<Long> offset0 = coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, P0);
        Optional<Long> offset1 = coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, P1);
        long logEnd = coordinator.logEndOffset();

        // Every record of the log is a serialized coordinator record in a batch of magic v2.
        long records = 0;
        long offset = coordinator.log().logStartOffset();
        while (offset < logEnd) {
            Records read = coordinator.log().read(offset, 300);
            for (RecordBatch batch : read.batches()) {
                assertEquals(RecordBatch.MAGIC_VALUE_V2, batch.magic());
                assertEquals(CompressionType.NONE, batch.compressionType());
                for (Record record : batch) {
                    new GroupCoordinatorRecordSerde().deserialize(record.key(), record.value());
                    records++;
                }
                offset = batch.nextOffset();
            }
        }
        assertEquals(logEnd, records);

        sim.failover(1, 100, 200, true);
        sim.runUntil(5_301);
        assertEquals(HeartbeatSimCoordinator.Status.ACTIVE, coordinator.status());
        assertEquals(1, coordinator.coordinatorNodeId());
        assertEquals(1, coordinator.loadsCompared());
        assertTrue(traced(5_300, 5_300, "coordinator 2 on node 1 loaded " + logEnd + " records"));
        ConsumerGroup after = sim.group().orElseThrow();
        assertEquals(epochBefore, after.groupEpoch());
        assertEquals(membersBefore, members(after));
        assertEquals(offset0, coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, P0));
        assertEquals(offset1, coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, P1));

        sim.runUntil(15_000);
        assertEquals(Set.of(P0, P1), union(consumers));
        assertEquals(List.of(), sim.violations());
    }

    private static Map<String, String> members(ConsumerGroup group) {
        Map<String, String> members = new TreeMap<>();
        for (ConsumerGroupMember member : group.members().values()) {
            members.put(member.memberId(), member.memberEpoch() + " " + member.state() + " " + new TreeMap<>(member.assignedPartitions()));
        }
        return members;
    }

    /**
     * The partition moves to node 1, but node 0 learns it two seconds later. Meanwhile the
     * consumers keep sending their requests to node 0, which answers from its own state. Its
     * writes cannot be committed: a commit waits until node 0 unloads the coordinator, then
     * fails with NOT_COORDINATOR, and the consumer commits again on node 1.
     */
    @Test
    public void testDeposedLeaderServesUntilItLearnsItLostThePartition() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver[] consumers = twoStableConsumers(sim);
        TopicPartition p1 = consumers[0].consumer.assignedPartitions().iterator().next();
        HeartbeatSimCoordinator coordinator = sim.coordinator();
        assertEquals(0, coordinator.coordinatorNodeId());

        sim.failover(1, 100, 400, 2_000, true);
        sim.at(4_000, "C1 commits", () -> consumers[0].commitSyncLater(Map.of(p1, 42L)));
        sim.runUntil(4_900);
        assertEquals(HeartbeatSimCoordinator.Status.ACTIVE, coordinator.status());
        assertEquals(1, coordinator.coordinatorNodeId());
        // Node 0 answers the heartbeats after node 1 took the partition over.
        assertTrue(traced(3_100, 4_000, "HB epoch", "-> NONE"));
        // The commit waits on node 0, and node 1 does not have it.
        assertFalse(traced(4_000, 4_900, "C1 commit epoch"));
        assertEquals(Optional.empty(), coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, p1));

        sim.runUntil(5_001);
        assertTrue(traced(5_000, 5_000, "C1 commit epoch", "=NOT_COORDINATOR"));
        sim.runUntil(10_000);
        assertEquals(Optional.of(42L), coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, p1));
        assertEquals(Set.of(P0, P1), union(consumers));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The log directory of the leader fails: its appends fail with KafkaStorageException, which
     * the consumers get as NOT_COORDINATOR, until the partition moves.
     */
    @Test
    public void testLogDirectoryFailure() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver[] consumers = twoStableConsumers(sim);
        TopicPartition p1 = consumers[0].consumer.assignedPartitions().iterator().next();
        sim.failLogDir();
        consumers[0].commitSyncLater(Map.of(p1, 3L));
        sim.at(3_500, "failover", () -> sim.failover(2, 0, 100, true));
        sim.runUntil(3_400);
        assertTrue(traced(3_000, 3_400, "coordinator batch of [C1 OFFSET_COMMIT] fails with KafkaStorageException"));
        assertTrue(traced(3_000, 3_400, "C1 commit epoch", "=NOT_COORDINATOR"));

        sim.runUntil(10_000);
        HeartbeatSimCoordinator coordinator = sim.coordinator();
        assertEquals(2, coordinator.coordinatorNodeId());
        assertEquals(Optional.of(3L), coordinator.committedOffset(HeartbeatSimulation.GROUP_ID, p1));
        assertEquals(Set.of(P0, P1), union(consumers));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A static consumer restarts while its classic group is stable, with fewer protocols: the
     * group replaces the member id of the instance and writes it, but a follower lags for longer
     * than the write timeout. Meanwhile another instance replaces that member with all the
     * protocols. When the first write times out, the group reverts the replacement of a member
     * that is not in the group anymore. The group still accepts a consumer of the protocol that
     * all its members support.
     */
    @Test
    @Disabled("A classic group reverts a static member replacement whose write failed after another replacement: its counts of supported protocols drift, so it rejects consumers that it should accept")
    public void testStaticMemberReplacementRevertedAfterAnotherReplacement() {
        HeartbeatSimulation.Params params = HeartbeatSimulation.Params.scripted(Map.of("t0", 2));
        params.classicAssignors = List.of("range", "cooperative-sticky");
        HeartbeatSimulation sim = simulation = HeartbeatSimulation.scripted(params);
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", "instance-1", Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(10_000);
        assertEquals(Set.of(P0, P1), union(c1, c2));

        sim.lagReplication(8_000);
        c1.consumer.crash();
        params.classicAssignors = List.of("range");
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", "instance-1", Set.of("t0"));
        sim.runUntil(10_500);
        c3.consumer.crash();
        params.classicAssignors = List.of("range", "cooperative-sticky");
        HeartbeatSimulation.Driver c4 = sim.startClassic("C4", "instance-1", Set.of("t0"));
        sim.runUntil(20_000);
        assertEquals(List.of(), violations("classic-protocol-counts"));
        params.classicAssignors = List.of("cooperative-sticky");
        HeartbeatSimulation.Driver c5 = sim.startClassic("C5", null, Set.of("t0"));
        sim.runUntil(40_000);
        assertFalse(c5.consumer.isFatal());
        assertEquals(Set.of(P0, P1), union(c2, c4, c5));
    }

    /**
     * A follower lags while C1 commits, then the partition moves to node 1. The follower catches
     * up while the coordinator thread of node 1 is busy, between the end of the load and the
     * activation of the coordinator. The coordinator still commits the high watermark of its log.
     */
    @Test
    @Disabled("The committed offset misses the high watermark updates between the end of the load and the registration of the listener")
    public void testHighWatermarkUpdatedBeforeActivation() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver[] consumers = twoStableConsumers(sim);
        TopicPartition p1 = consumers[0].consumer.assignedPartitions().iterator().next();
        HeartbeatSimCoordinator coordinator = sim.coordinator();

        sim.lagReplication(600);
        consumers[0].commitSyncLater(Map.of(p1, 8L));
        sim.at(3_300, "failover", () -> sim.failover(1, 0, 200, true));
        // The load ends at 3,500 and the follower catches up at 3,601, while the thread is busy.
        sim.at(3_450, "stall", () -> sim.stallCoordinator(300));
        sim.runUntil(3_751);
        assertEquals(HeartbeatSimCoordinator.Status.ACTIVE, coordinator.status());
        assertEquals(List.of(), violations("missed-high-watermark"));
    }

    /**
     * The requests of C2 are lost until after its session expires, and the write of the session
     * timeout takes longer than offsets.commit.timeout.ms to be committed: the timer operation
     * fails, and CoordinatorTimerImpl schedules it again. C2 rejoins with the same member id in
     * the meantime. The retry of the old session timeout does not fence the member that rejoined.
     */
    @Test
    @Disabled("CoordinatorTimerImpl schedules a timer whose write failed again under its key, over the newer timer that the " +
        "shard scheduled since: the retry of a session timeout whose write timed out fences the member that rejoined")
    public void testRetryOfTimedOutSessionTimeoutDoesNotFenceTheRejoinedMember() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver[] consumers = twoStableConsumers(sim);
        HeartbeatSimulation.Driver c2 = consumers[1];
        String memberId = c2.consumer.memberId();

        sim.partition(c2, 3000, 9500);
        sim.slowReplication(operation -> operation.equals("Timeout(key=session-timeout-group-" + memberId + ")"), 6000);
        sim.runUntil(30_000);
        assertTrue(traced(8000, 15_000, "coordinator write of Timeout(key=session-timeout-group-" + memberId + ") times out"),
            "the write of the session timeout of C2 times out");
        assertTrue(traced(9500, 20_000, "C2 HB epoch 0"), "C2 rejoins");

        assertEquals(List.of(), violations("timer-retry-overrides-newer-timer"));
    }
}
