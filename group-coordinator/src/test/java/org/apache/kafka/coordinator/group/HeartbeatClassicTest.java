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

import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.SyncGroupRequest;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Consumers of the classic protocol in classic groups and in consumer groups, alone or with
 * consumers of the consumer protocol.
 */
public class HeartbeatClassicTest {

    @BeforeAll
    public static void setUpLogging() {
        HeartbeatSimulation.setLogLevel(Level.OFF);
    }

    @AfterAll
    public static void resetLogging() {
        HeartbeatSimulation.resetLogLevel();
    }

    private static HeartbeatSimulation simulation(String classicAssignors, String migrationPolicy) {
        return simulation(classicAssignors, migrationPolicy, 0);
    }

    private static HeartbeatSimulation simulation(String classicAssignors, String migrationPolicy, int initialRebalanceDelayMs) {
        return simulation(Map.of("t0", 4), classicAssignors, migrationPolicy, initialRebalanceDelayMs);
    }

    private static HeartbeatSimulation simulation(Map<String, Integer> topics, String classicAssignors, String migrationPolicy,
                                                  int initialRebalanceDelayMs) {
        HeartbeatSimulation.Params params = HeartbeatSimulation.Params.scripted(topics);
        params.classicAssignors = List.of(classicAssignors.split(","));
        params.migrationPolicy = migrationPolicy;
        params.initialRebalanceDelayMs = initialRebalanceDelayMs;
        return HeartbeatSimulation.scripted(params);
    }

    /** The settings of a classic consumer of the scripted scenarios, capped at the given versions. */
    private static HeartbeatSimClassicClients.ClassicConfig oldClient(String client, Map<ApiKeys, Short> maxVersions) {
        return new HeartbeatSimClassicClients.ClassicConfig(6000, 500, 10_000, client, maxVersions);
    }

    /**
     * Checks the convergence, then prints the trace if the run has a violation or if verbose.
     */
    private static void finish(String test, HeartbeatSimulation sim) {
        sim.checkConvergenceNow();
        sim.shutdown();
        if (!sim.violations().isEmpty() || Boolean.getBoolean("heartbeat.sim.verbose")) {
            System.out.println("=== " + test);
            sim.trace().forEach(System.out::println);
        }
    }

    private static Set<TopicPartition> union(HeartbeatSimulation.Driver... drivers) {
        Set<TopicPartition> all = new HashSet<>();
        for (HeartbeatSimulation.Driver d : drivers) all.addAll(d.consumer.assignedPartitions());
        return all;
    }

    private static Set<TopicPartition> allPartitions() {
        Set<TopicPartition> all = new HashSet<>();
        for (int p = 0; p < 4; p++) all.add(new TopicPartition("t0", p));
        return all;
    }

    /**
     * Classic consumers form a classic group.
     */
    @ParameterizedTest
    @ValueSource(strings = {"range", "cooperative-sticky", "range,cooperative-sticky"})
    public void testClassicGroup(String assignors) {
        HeartbeatSimulation sim = simulation(assignors, "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(20_000);
        finish("testClassicGroup " + assignors, sim);
        assertTrue(sim.classicGroup().isPresent());
        assertEquals(allPartitions(), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A consumer of the consumer protocol and a classic consumer share a consumer group.
     */
    @ParameterizedTest
    @ValueSource(strings = {"range", "cooperative-sticky", "range,cooperative-sticky"})
    public void testMixedConsumerGroup(String assignors) {
        HeartbeatSimulation sim = simulation(assignors, "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3_000);
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(20_000);
        finish("testMixedConsumerGroup " + assignors, sim);
        assertTrue(sim.group().isPresent());
        assertEquals(allPartitions(), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The consumer of the consumer protocol leaves a group of classic consumers: the group stays
     * a consumer group if the policy does not allow the downgrade.
     */
    @ParameterizedTest
    @ValueSource(strings = {"bidirectional", "upgrade"})
    public void testOnlyClassicMembersLeft(String migrationPolicy) {
        HeartbeatSimulation sim = simulation("range,cooperative-sticky", migrationPolicy);
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3_000);
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", null, Set.of("t0"));
        sim.runUntil(15_000);
        c1.closeLater(CloseOptions.GroupMembershipOperation.DEFAULT);
        sim.runUntil(40_000);
        finish("testOnlyClassicMembersLeft " + migrationPolicy, sim);
        assertEquals(migrationPolicy.equals("upgrade"), sim.group().isPresent());
        assertEquals(migrationPolicy.equals("bidirectional"), sim.classicGroup().isPresent());
        assertEquals(allPartitions(), union(c2, c3));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A consumer of the consumer protocol joins a classic group, which is converted to a
     * consumer group.
     */
    @ParameterizedTest
    @ValueSource(strings = {"range", "cooperative-sticky", "range,cooperative-sticky"})
    public void testUpgrade(String assignors) {
        HeartbeatSimulation sim = simulation(assignors, "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(15_000);
        assertTrue(sim.classicGroup().isPresent());
        HeartbeatSimulation.Driver c3 = sim.start("C3", null, Set.of("t0"));
        sim.runUntil(40_000);
        finish("testUpgrade " + assignors, sim);
        assertTrue(sim.group().isPresent());
        assertEquals(allPartitions(), union(c1, c2, c3));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A consumer of the consumer protocol joins a classic group whose first join phase has not
     * completed yet, so the classic group has no protocol.
     */
    @Test
    @Disabled("ConsumerGroup#fromClassicGroup reads the protocol of a classic group that has none before its first generation: the joining consumer gets UNKNOWN_SERVER_ERROR and fails")
    public void testUpgradeDuringFirstJoinPhase() {
        HeartbeatSimulation sim = simulation("range,cooperative-sticky", "bidirectional", 3000);
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        sim.runUntil(500);
        assertTrue(sim.classicGroup().isPresent());
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0"));
        sim.runUntil(30_000);
        finish("testUpgradeDuringFirstJoinPhase", sim);
        assertTrue(sim.group().isPresent());
        assertEquals(allPartitions(), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A consumer of the consumer protocol joins a classic group of cooperative members after a
     * member joined while the group was waiting for the assignment of the leader: the group
     * cleared the assignments of the members, but they still own their partitions.
     */
    @Test
    @Disabled("ConsumerGroup#fromClassicGroup takes the assignments that the classic group cleared, not the partitions that the cooperative members still own: they are given to other members")
    public void testUpgradeAfterAssignmentsWereCleared() {
        HeartbeatSimulation sim = simulation("cooperative-sticky", "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(10_000);
        assertEquals(allPartitions(), union(c1, c2));
        // The leader holds back its assignment of the next two generations.
        for (int i = 0; i < 2; i++) {
            sim.delayRequest("C1", ApiKeys.SYNC_GROUP, r -> !((SyncGroupRequest) r).data().assignments().isEmpty(), 2_000);
        }
        // C4 joins while the group waits for the assignment of generation 2, which clears the
        // assignments; C5 joins while the group waits for the assignment of generation 3.
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", null, Set.of("t0"));
        sim.runUntil(11_000);
        HeartbeatSimulation.Driver c4 = sim.startClassic("C4", null, Set.of("t0"));
        sim.runUntil(13_000);
        HeartbeatSimulation.Driver c5 = sim.start("C5", null, Set.of("t0"));
        sim.runUntil(40_000);
        finish("testUpgradeAfterAssignmentsWereCleared", sim);
        assertTrue(sim.group().isPresent());
        assertEquals(allPartitions(), union(c1, c2, c3, c4, c5));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A second instance with the same group.instance.id replaces a static member: the first
     * instance is fenced and its poll throws.
     */
    @Test
    public void testStaticMemberFencedByNewInstance() {
        HeartbeatSimulation sim = simulation("cooperative-sticky", "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", "instance-1", Set.of("t0"));
        sim.runUntil(5_000);
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", "instance-1", Set.of("t0"));
        sim.runUntil(15_000);
        finish("testStaticMemberFencedByNewInstance", sim);
        assertTrue(c1.consumer.isClosed());
        assertEquals(allPartitions(), c2.consumer.assignedPartitions());
    }

    /**
     * The consumer group removes its only consumer of the consumer protocol when its session
     * times out and is converted to a classic group. The consumer comes back.
     */
    @Test
    @Disabled("A heartbeat of a removed member to a group converted to a classic group gets GROUP_ID_NOT_FOUND, which the consumer treats as fatal, instead of an error that makes it rejoin")
    public void testConsumerRemovedFromDowngradedGroup() {
        HeartbeatSimulation sim = simulation("cooperative-sticky", "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3_000);
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(10_000);
        assertTrue(sim.group().isPresent());
        // The requests of C1 are lost for longer than the session timeout.
        sim.partition(c1, 10_000, 18_000);
        sim.runUntil(60_000);
        finish("testConsumerRemovedFromDowngradedGroup", sim);
        assertEquals(allPartitions(), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The JoinGroup of a classic member arrives after the consumer group removed the member,
     * with the partitions that the member still owns.
     */
    @Test
    @Disabled("A consumer group creates a new member for a JoinGroup with the id of a removed member, and ignores the partitions that the member reports as owned")
    public void testRemovedClassicMemberRejoins() {
        HeartbeatSimulation sim = simulation("cooperative-sticky", "upgrade");
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3_000);
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(10_000);
        assertEquals(2, c2.consumer.assignedPartitions().size());
        // C3 joins: C2 rejoins, and its JoinGroup arrives after the rebalance timeout.
        sim.delayRequest("C2", ApiKeys.JOIN_GROUP, r -> true, 12_000);
        HeartbeatSimulation.Driver c3 = sim.start("C3", null, Set.of("t0"));
        sim.runUntil(60_000);
        finish("testRemovedClassicMemberRejoins", sim);
        assertEquals(allPartitions(), union(c1, c2, c3));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A consumer of the consumer protocol joins a classic group whose leader uses a custom
     * assignor that writes user data in its assignments: the coordinator refuses the upgrade with
     * GROUP_ID_NOT_FOUND, the consumer fails, and the classic group goes on.
     */
    @Test
    public void testUpgradeRefusedForCustomAssignorUserData() {
        HeartbeatSimulation sim = simulation(HeartbeatSimClassicClients.UserDataAssignor.NAME, "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(10_000);
        assertTrue(sim.classicGroup().isPresent());
        HeartbeatSimulation.Driver c3 = sim.start("C3", null, Set.of("t0"));
        sim.runUntil(30_000);
        finish("testUpgradeRefusedForCustomAssignorUserData", sim);
        assertTrue(sim.classicGroup().isPresent());
        assertTrue(c3.consumer.isFatal());
        assertEquals("upgrade-refused:custom-assignor-user-data", c3.expectedFailure);
        assertEquals(allPartitions(), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The same upgrade with a custom assignor that writes no user data in its assignments
     * succeeds: the user data of the subscriptions does not stop it.
     */
    @Test
    public void testUpgradeWithSubscriptionUserData() {
        HeartbeatSimulation sim = simulation("sticky", "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(10_000);
        assertTrue(sim.classicGroup().isPresent());
        HeartbeatSimulation.Driver c3 = sim.start("C3", null, Set.of("t0"));
        sim.runUntil(40_000);
        finish("testUpgradeWithSubscriptionUserData", sim);
        assertTrue(sim.group().isPresent());
        assertEquals(allPartitions(), union(c1, c2, c3));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The policy forbids the upgrade: a consumer of the consumer protocol cannot join the
     * classic group, and a classic consumer cannot join the consumer group under the disabled
     * policy. Both fail with the documented errors.
     */
    @ParameterizedTest
    @ValueSource(strings = {"downgrade", "disabled"})
    public void testConversionForbiddenByPolicy(String migrationPolicy) {
        HeartbeatSimulation sim = simulation("range", migrationPolicy);
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        sim.runUntil(5_000);
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0"));
        sim.runUntil(15_000);
        assertTrue(sim.classicGroup().isPresent());
        assertTrue(c2.consumer.isFatal());
        assertEquals("upgrade-refused:upgrade-disabled", c2.expectedFailure);
        assertEquals(allPartitions(), c1.consumer.assignedPartitions());
        // The classic consumer leaves: the empty classic group becomes a consumer group, whatever the policy.
        c1.closeLater(CloseOptions.GroupMembershipOperation.DEFAULT);
        sim.runUntil(20_000);
        assertTrue(c1.consumer.isClosed());
        HeartbeatSimulation.Driver c3 = sim.start("C3", null, Set.of("t0"));
        sim.runUntil(30_000);
        assertTrue(sim.group().isPresent());
        HeartbeatSimulation.Driver c4 = sim.startClassic("C4", null, Set.of("t0"));
        sim.runUntil(45_000);
        finish("testConversionForbiddenByPolicy " + migrationPolicy, sim);
        assertTrue(sim.group().isPresent());
        if (migrationPolicy.equals("disabled")) {
            assertTrue(c4.consumer.isClosed());
            assertEquals("classic-join-refused:migration-disabled", c4.expectedFailure);
            assertEquals(allPartitions(), c3.consumer.assignedPartitions());
        } else {
            assertEquals(allPartitions(), union(c3, c4));
        }
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The leader assigns no partition to a member, which gets an empty assignment from the
     * coordinator: the Java consumer cannot read it and its poll throws an IllegalStateException.
     */
    @Test
    public void testMemberLeftOutByLeader() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2), HeartbeatSimClassicClients.PartialAssignor.NAME, "bidirectional", 0);
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(10_000);
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", null, Set.of("t0"));
        sim.runUntil(30_000);
        finish("testMemberLeftOutByLeader", sim);
        assertTrue(sim.classicGroup().isPresent());
        assertTrue(c3.leftOutByLeader);
        assertTrue(c3.consumer.isClosed());
        assertEquals(Set.of(new TopicPartition("t0", 0), new TopicPartition("t0", 1)), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * Classic consumers of an old client, whose JoinGroup does not require a member id (v3),
     * whose SyncGroup carries no protocol type nor name (v2) and whose LeaveGroup has no batch
     * (v2), form a classic group, which a consumer of the consumer protocol upgrades.
     */
    @Test
    public void testOldClientsUpgrade() {
        HeartbeatSimulation sim = simulation("range", "bidirectional");
        Map<ApiKeys, Short> java20 = Map.of(ApiKeys.JOIN_GROUP, (short) 3, ApiKeys.SYNC_GROUP, (short) 2,
            ApiKeys.HEARTBEAT, (short) 2, ApiKeys.LEAVE_GROUP, (short) 2, ApiKeys.OFFSET_COMMIT, (short) 4);
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"), oldClient("java-2.0", java20));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"), oldClient("java-2.0", java20));
        sim.runUntil(10_000);
        assertTrue(sim.classicGroup().isPresent());
        assertEquals(allPartitions(), union(c1, c2));
        HeartbeatSimulation.Driver c3 = sim.start("C3", null, Set.of("t0"));
        sim.runUntil(30_000);
        assertTrue(sim.group().isPresent());
        assertEquals(allPartitions(), union(c1, c2, c3));
        c2.closeLater(CloseOptions.GroupMembershipOperation.DEFAULT);
        sim.runUntil(45_000);
        finish("testOldClientsUpgrade", sim);
        assertTrue(c2.consumer.isClosed());
        assertEquals(allPartitions(), union(c1, c3));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A classic member sends its SyncGroup after the group was converted to a consumer group
     * between its JoinGroup and SyncGroup responses; the group's protocol is not the first one of
     * the member's list. The consumer group checks the protocol name of a SyncGroup v5 against
     * the member's first protocol and rejects it (sync-protocol-after-upgrade); a SyncGroup v4
     * has no protocol name, so the member only learns that it must rejoin.
     */
    @ParameterizedTest
    @ValueSource(shorts = {4, 5})
    public void testSyncGroupVersionAfterUpgrade(short syncVersion) {
        HeartbeatSimulation sim = simulation("cooperative-sticky", "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(10_000);
        assertTrue(sim.classicGroup().isPresent());
        // C3 lists range first; the group runs cooperative-sticky. It holds back its SyncGroup
        // while a consumer of the consumer protocol upgrades the group.
        sim.delayRequest("C3", ApiKeys.SYNC_GROUP, r -> true, 1_000);
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", null, Set.of("t0"), List.of("range", "cooperative-sticky"),
            oldClient("java", Map.of(ApiKeys.SYNC_GROUP, syncVersion)));
        sim.runUntil(10_300);
        HeartbeatSimulation.Driver c4 = sim.start("C4", null, Set.of("t0"));
        sim.runUntil(40_000);
        finish("testSyncGroupVersionAfterUpgrade v" + syncVersion, sim);
        assertTrue(sim.group().isPresent());
        if (syncVersion >= 5) {
            assertEquals(List.of("sync-protocol-after-upgrade"),
                sim.violations().stream().map(HeartbeatSimulationTest::kindOf).distinct().toList());
        } else {
            assertEquals(allPartitions(), union(c1, c2, c3, c4));
            assertEquals(List.of(), sim.violations());
        }
    }

    /**
     * A static consumer restarts during a rebalance: its JoinGroup without member id replaces the
     * member of the stopped instance, in memory. The coordinator moves before the leader's
     * SyncGroup writes the generation, so the new leader maps the instance to the member id of
     * the stopped instance again, and fences the new instance.
     */
    @Test
    @Disabled("The replacement of a static member during a rebalance is not written before the JoinGroup response: a failover " +
        "before the leader's SyncGroup is written brings back the old member id and fences the live instance with FENCED_INSTANCE_ID")
    public void testStaticReplacementLostOnFailover() {
        HeartbeatSimulation sim = simulation("cooperative-sticky", "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", "instance-1", Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", "instance-2", Set.of("t0"));
        sim.runUntil(10_000);
        assertEquals(allPartitions(), union(c1, c2));
        // C2 stops; C3 replaces it while C4 makes the group rebalance. The leader holds back the
        // assignment of the next generation, and the coordinator moves without it.
        sim.at(10_000, "crash C2", () -> c2.consumer.crash());
        sim.delayRequest("C1", ApiKeys.SYNC_GROUP, r -> !((SyncGroupRequest) r).data().assignments().isEmpty(), 3_000);
        HeartbeatSimulation.Driver c4 = sim.startClassic("C4", null, Set.of("t0"));
        sim.runUntil(10_100);
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", "instance-2", Set.of("t0"));
        sim.runUntil(12_000);
        assertTrue(c3.consumer.memberEpoch() > 0, "C3 joined: " + c3.consumer);
        sim.failover(1, 0, false);
        sim.runUntil(40_000);
        finish("testStaticReplacementLostOnFailover", sim);
        assertTrue(!c3.consumer.isClosed(), "C3 was fenced");
        assertEquals(allPartitions(), union(c1, c3, c4));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A static consumer restarts while its classic group has as many members as group.max.size:
     * its JoinGroup without member id replaces the member of its instance, so the group does not
     * grow, but the coordinator rejects it with GROUP_MAX_SIZE_REACHED until the old member's
     * session times out. A consumer group accepts the same JoinGroup.
     */
    @Test
    @Disabled("GroupMetadataManager#acceptJoiningMember counts a static member that replaces its own instance as a new " +
        "member: a full classic group rejects the restart with GROUP_MAX_SIZE_REACHED, which the Java consumer throws")
    public void testStaticRestartInFullClassicGroup() {
        HeartbeatSimulation.Params params = HeartbeatSimulation.Params.scripted(Map.of("t0", 4));
        params.classicAssignors = List.of("cooperative-sticky");
        params.classicGroupMaxSize = 2;
        HeartbeatSimulation sim = HeartbeatSimulation.scripted(params);
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", "instance-1", Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", "instance-2", Set.of("t0"));
        sim.runUntil(10_000);
        assertEquals(allPartitions(), union(c1, c2));
        sim.at(10_000, "crash C2", () -> c2.consumer.crash());
        sim.runUntil(11_000);
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", "instance-2", Set.of("t0"));
        sim.runUntil(30_000);
        finish("testStaticRestartInFullClassicGroup", sim);
        assertTrue(!c3.consumer.isClosed(), "C3 stopped: " + c3.consumer);
        assertEquals(allPartitions(), union(c1, c3));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A static consumer restarts with one more topic while its classic group is stable: the
     * coordinator gives it the assignment of the member it replaces without a rebalance, so
     * nobody consumes the new topic (KAFKA-12759).
     */
    @Test
    @Disabled("KAFKA-12759: a static member that rejoins a stable classic group with a different subscription takes the " +
        "assignment of the member it replaces; the group does not rebalance")
    public void testStaticRestartWithNewTopic() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2, "t1", 2), "cooperative-sticky", "bidirectional", 0);
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", "instance-1", Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", "instance-2", Set.of("t0"));
        sim.runUntil(10_000);
        sim.at(10_000, "crash C2", () -> c2.consumer.crash());
        sim.runUntil(11_000);
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", "instance-2", Set.of("t0", "t1"));
        sim.runUntil(40_000);
        finish("testStaticRestartWithNewTopic", sim);
        assertEquals(Set.of(new TopicPartition("t0", 0), new TopicPartition("t0", 1), new TopicPartition("t1", 0),
            new TopicPartition("t1", 1)), union(c1, c3));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A static consumer of the consumer protocol replaces, with the same subscription, a member
     * of a classic group whose first generation has no assignment yet, because its leader stopped
     * before the SyncGroup: the converted consumer group keeps the empty assignment of the
     * classic group, and its group epoch does not move, so it never computes one.
     */
    @Test
    @Disabled("ConsumerGroup#fromClassicGroup sets the assignment epoch to the generation of the classic group; a static " +
        "member that replaces a member with the same subscription does not bump the group epoch, so the empty assignment stays")
    public void testUpgradeByStaticReplacementKeepsEmptyAssignment() {
        HeartbeatSimulation sim = simulation("cooperative-sticky", "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", "instance-1", Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        // The SyncGroup requests of the first generation are lost, and the static consumer stops.
        sim.delayRequest("C1", ApiKeys.SYNC_GROUP, r -> true, -1);
        sim.delayRequest("C2", ApiKeys.SYNC_GROUP, r -> true, -1);
        sim.runUntil(1_000);
        assertTrue(sim.classicGroup().isPresent());
        sim.at(1_000, "crash C1", () -> c1.consumer.crash());
        sim.runUntil(1_500);
        HeartbeatSimulation.Driver c3 = sim.start("C3", "instance-1", Set.of("t0"));
        sim.runUntil(40_000);
        finish("testUpgradeByStaticReplacementKeepsEmptyAssignment", sim);
        assertTrue(sim.group().isPresent());
        assertEquals(allPartitions(), union(c2, c3));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A classic consumer rejoins its classic group when the other member leaves, but its JoinGroup
     * arrives late: the connection breaks first, and the consumer joins again and gets every
     * partition. A consumer of the consumer protocol upgrades the group, then the late JoinGroup
     * arrives with the owned partitions of before (none, for the eager protocol). The consumer
     * group takes the partitions that they do not list as revoked and gives them to the new
     * member while the classic consumer still holds them.
     */
    @Test
    @Disabled("A classic JoinGroup that the consumer gave up on reaches the consumer group after the consumer got more " +
        "partitions; CurrentAssignmentBuilder trusts its owned partitions and releases the others while the consumer holds them")
    public void testStaleClassicJoinReleasesHeldPartitions() {
        HeartbeatSimulation sim = simulation("range", "bidirectional");
        HeartbeatSimulation.Driver c0 = sim.startClassic("C0", null, Set.of("t0"));
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        sim.runUntil(8_000);
        assertEquals(allPartitions(), union(c0, c1));
        // C1 rejoins when the group removes C0. Its JoinGroup arrives late: the connection breaks
        // first, and the consumer sends the JoinGroup again.
        sim.delayRequest("C1", ApiKeys.JOIN_GROUP, r -> true, 5_000);
        sim.at(8_000, "crash C0", () -> c0.consumer.crash());
        sim.at(13_700, "disconnect C1", () -> c1.disconnect("+0"));
        sim.runUntil(13_900);
        assertEquals(allPartitions(), c1.consumer.assignedPartitions());
        // C2 upgrades the group; C1 does not hear of the rebalance before its first JoinGroup arrives.
        sim.partition(c1, 13_900, 18_700);
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0"));
        sim.runUntil(40_000);
        finish("testStaleClassicJoinReleasesHeldPartitions", sim);
        assertEquals(allPartitions(), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The topic of a stable classic group is re-created with fewer partitions, then a consumer of
     * the consumer protocol upgrades the group before the classic members rejoin. The consumer
     * group takes the classic assignment by topic name, so its members have partitions of the new
     * topic that do not exist, and the uniform assignor fails on them: the heartbeat that upgrades
     * the group gets UNKNOWN_SERVER_ERROR.
     */
    @Test
    @Disabled("Utils#toTopicPartitionMap maps the partitions of a classic assignment to the topic id of the same name " +
        "without checking that they exist; the uniform assignor fails on them with ArrayIndexOutOfBoundsException")
    public void testUpgradeAfterTopicRecreatedWithFewerPartitions() {
        HeartbeatSimulation.Params params = HeartbeatSimulation.Params.scripted(Map.of("t0", 4));
        params.classicAssignors = List.of("range");
        params.migrationPolicy = "bidirectional";
        params.assignor = "uniform";
        HeartbeatSimulation sim = HeartbeatSimulation.scripted(params);
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(5_000);
        assertEquals(allPartitions(), union(c1, c2));
        sim.deleteTopic("t0");
        sim.createTopic("t0", 2);
        HeartbeatSimulation.Driver c3 = sim.start("C3", null, Set.of("t0"));
        sim.runUntil(40_000);
        finish("testUpgradeAfterTopicRecreatedWithFewerPartitions", sim);
        assertTrue(sim.group().isPresent());
        assertTrue(c3.consumer.memberEpoch() > 0);
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A classic consumer joins a consumer group whose static consumer of the consumer protocol
     * stopped without leaving: the stopped member never releases the partitions of the classic
     * member's target, so its SyncGroup returns none. A classic consumer then restarts the static
     * instance with the same subscription, which converts the group to a classic group without a
     * rebalance. The classic group stores the target as the first member's assignment, at the
     * generation that the member is at, so the member never gets its partitions.
     */
    @Test
    @Disabled("ClassicGroup#fromConsumerGroup stores the target assignment as the classic assignment of each member; a " +
        "downgrade by a static member replacement without a subscription change does not rebalance, so a member whose target " +
        "was not delivered stays at its generation without its partitions")
    public void testDowngradeKeepsUndeliveredAssignment() {
        HeartbeatSimulation sim = simulation("cooperative-sticky", "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.start("C1", "instance-1", Set.of("t0"));
        sim.runUntil(3_000);
        assertEquals(allPartitions(), c1.consumer.assignedPartitions());
        sim.at(3_000, "crash C1", () -> c1.consumer.crash());
        sim.runUntil(3_500);
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(5_000);
        assertTrue(sim.group().isPresent());
        // The restart of the static instance, before the session of the stopped member times out.
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", "instance-1", Set.of("t0"));
        sim.runUntil(40_000);
        finish("testDowngradeKeepsUndeliveredAssignment", sim);
        assertTrue(sim.classicGroup().isPresent());
        assertEquals(allPartitions(), union(c2, c3));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A classic consumer restarts the static instance of the only consumer of the consumer
     * protocol, which stopped without leaving: the coordinator converts the group to a classic
     * group without a rebalance, in which the classic consumer is the only member and the leader.
     * Its JoinGroup response, of the consumer group, names no leader, so the consumer does not
     * rejoin when its topic gets more partitions.
     */
    @Test
    @Disabled("GroupMetadataManager#classicGroupJoinToConsumerGroup answers the JoinGroup that downgrades the group without " +
        "a rebalance with no leader, while ClassicGroup#add makes the first member the leader: the leader does not know it, " +
        "so no member rebalances when the metadata of the topics changes")
    public void testDowngradeLeaderUnaware() {
        HeartbeatSimulation.Params params = HeartbeatSimulation.Params.scripted(Map.of("t0", 4));
        params.classicAssignors = List.of("cooperative-sticky");
        params.migrationPolicy = "bidirectional";
        // The consumers refresh their metadata every 5 seconds.
        params.minMetadataMaxAgeMs = 5_000;
        params.maxMetadataMaxAgeMs = 5_000;
        HeartbeatSimulation sim = HeartbeatSimulation.scripted(params);
        HeartbeatSimulation.Driver c1 = sim.start("C1", "instance-1", Set.of("t0"));
        sim.runUntil(3_000);
        assertEquals(allPartitions(), c1.consumer.assignedPartitions());
        sim.at(3_000, "crash C1", () -> c1.consumer.crash());
        // The restart of the static instance, before the session of the stopped member times out.
        sim.runUntil(3_500);
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", "instance-1", Set.of("t0"));
        sim.runUntil(10_000);
        assertTrue(sim.classicGroup().isPresent());
        assertEquals(allPartitions(), c2.consumer.assignedPartitions());
        sim.addPartitions("t0", 6);
        sim.runUntil(40_000);
        finish("testDowngradeLeaderUnaware", sim);
        Set<TopicPartition> all = new HashSet<>();
        for (int p = 0; p < 6; p++) all.add(new TopicPartition("t0", p));
        assertEquals(all, c2.consumer.assignedPartitions());
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A classic consumer holds the partitions of a topic in a consumer group and processes records
     * without calling poll. The topic is deleted and created again, and a consumer of the consumer
     * protocol subscribes to it: the coordinator gives it partitions of the new topic at once,
     * while the classic consumer, which knows partitions by name, still holds them.
     */
    @Test
    @Disabled("The consumer group knows partitions by topic id: CurrentAssignmentBuilder gives the partitions of a topic " +
        "created again to a member while a classic member that did not join again since the deletion holds the same names")
    public void testRecreatedPartitionHeldByName() {
        HeartbeatSimulation.Params params = HeartbeatSimulation.Params.scripted(Map.of("t0", 4, "t1", 2));
        params.classicAssignors = List.of("cooperative-sticky");
        params.migrationPolicy = "upgrade";
        HeartbeatSimulation sim = HeartbeatSimulation.scripted(params);
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t1"));
        sim.runUntil(2_000);
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        sim.runUntil(8_000);
        assertEquals(allPartitions(), c1.consumer.assignedPartitions());
        // C1 processes records for 15 seconds.
        c1.pause(15_000);
        sim.deleteTopic("t0");
        c2.subscribeLater(Set.of("t0", "t1"));
        sim.runUntil(10_000);
        sim.createTopic("t0", 4);
        sim.runUntil(12_000);
        Set<TopicPartition> both = new HashSet<>(c1.consumer.assignedPartitions());
        both.retainAll(c2.consumer.assignedPartitions());
        assertEquals(Set.of(), both);
        sim.runUntil(40_000);
        finish("testRecreatedPartitionHeldByName", sim);
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A static cooperative consumer that got its partitions in a generation that it joined with
     * none does not rejoin the next rebalance in time: the group keeps it in the generation with
     * the subscription of its last JoinGroup, so the leader gives its partitions to another member
     * while it still holds them (KAFKA-8626).
     */
    @Test
    @Disabled("KAFKA-8626: a static member that does not rejoin within the rebalance timeout stays in the generation with " +
        "the owned partitions of its last JoinGroup; the cooperative leader gives the partitions that it got since to others")
    public void testStaticMemberMissesRebalance() {
        HeartbeatSimulation sim = simulation("cooperative-sticky", "bidirectional");
        // The session timeout of the static member outlasts the rebalance timeout.
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", "instance-1", Set.of("t0"),
            new HeartbeatSimClassicClients.ClassicConfig(30_000, 500, 10_000, "latest", Map.of()));
        sim.runUntil(5_000);
        assertEquals(allPartitions(), c1.consumer.assignedPartitions());
        // C2 joins; the JoinGroup of C1 arrives after the rebalance timeout of 10 seconds.
        sim.delayRequest("C1", ApiKeys.JOIN_GROUP, r -> true, 12_000);
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(40_000);
        finish("testStaticMemberMissesRebalance", sim);
        assertEquals(allPartitions(), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The write of a classic member that joins a consumer group outlasts the write timeout but
     * stays in the log: the member gets COORDINATOR_NOT_AVAILABLE, and the coordinator, which
     * schedules the session timeout of the member only once the write succeeds, keeps the member
     * without one. The consumer stops; its member holds partitions forever.
     */
    @Test
    @Disabled("GroupMetadataManager#classicGroupJoinToConsumerGroup schedules the session and sync timeouts in the append " +
        "future: a write that times out but is committed later leaves the member without session timeout")
    public void testClassicJoinWriteTimeoutLeavesGhost() {
        // The policy keeps the group a consumer group when only classic members are left.
        HeartbeatSimulation sim = simulation("range", "upgrade");
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3_000);
        // C1 stops, so that no later write commits the slow one; the write of the member of C2
        // takes longer than the write timeout of 5 seconds, and C2 stops after the error.
        sim.at(3_000, "crash C1", () -> c1.consumer.crash());
        sim.slowReplication(request -> request.equals("C2 JOIN_GROUP"), 6_000);
        sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(8_030);
        sim.driver("C2").ifPresent(c2 -> c2.consumer.crash());
        sim.runUntil(12_000);
        HeartbeatSimulation.Driver c3 = sim.start("C3", null, Set.of("t0"));
        sim.runUntil(45_000);
        finish("testClassicJoinWriteTimeoutLeavesGhost", sim);
        assertEquals(allPartitions(), c3.consumer.assignedPartitions());
        assertEquals(List.of(), sim.violations());
    }

    /**
     * An eager sticky consumer leaves the group and joins it again with fewer topics: the
     * leader's StickyAssignor gives it back a partition of a topic that it no longer subscribes
     * to, because its user data names it as the owner at an older generation and another member
     * could take the partition. The consumer rejects the assignment and rejoins with the same
     * user data; with other layouts, the leader repeats the assignment at every generation.
     */
    @Test
    @Disabled("AbstractStickyAssignor#performReassignments moves a partition back to its owner of an older generation " +
        "without checking that the owner subscribes to its topic: the member rejects the assignment and the group rebalances again")
    public void testStickyAssignorAssignsUnsubscribedTopic() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2, "t1", 4), "sticky", "bidirectional", 0);
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0", "t1"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0", "t1"));
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", null, Set.of("t0", "t1"));
        sim.runUntil(10_000);
        assertEquals(2, c2.consumer.assignedPartitions().size());
        c2.unsubscribeLater();
        sim.runUntil(15_000);
        c2.subscribeLater(Set.of("t0"));
        sim.runUntil(40_000);
        finish("testStickyAssignorAssignsUnsubscribedTopic", sim);
        assertTrue(c1.consumer.isStable(), "C1 does not converge: " + c1.consumer);
        assertTrue(c2.consumer.isStable(), "C2 does not converge: " + c2.consumer);
        assertTrue(c3.consumer.isStable(), "C3 does not converge: " + c3.consumer);
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The leader of a classic group sends its assignment while the broker that leads the
     * coordinator partition loads it again.
     */
    @Test
    @Disabled("A SyncGroup gets COORDINATOR_LOAD_IN_PROGRESS while the coordinator loads, which the classic consumer throws from poll; the old coordinator returned REBALANCE_IN_PROGRESS")
    public void testSyncGroupWhileLoading() {
        HeartbeatSimulation sim = simulation("cooperative-sticky", "bidirectional");
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(10_000);
        sim.delayRequest("C1", ApiKeys.SYNC_GROUP, r -> !((SyncGroupRequest) r).data().assignments().isEmpty(), 600);
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", null, Set.of("t0"));
        // The join phase completes at about 10.1 s; the same broker leads the partition again
        // and loads it for one second.
        sim.at(10_300, "failover", () -> sim.failover(0, 0, 1_000, true));
        sim.runUntil(40_000);
        finish("testSyncGroupWhileLoading", sim);
        assertEquals(allPartitions(), union(c1, c2, c3));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The sticky assignors of a classic leader: C1 claims t0-0 at generation 1 and now subscribes
     * to t1 alone, which it holds entirely, so it cannot take part in the reassignment; C2 claims
     * t0-0 and t0-1 at generation 2 and C3 nothing, so the general assignment moves a partition of
     * t0 and looks up the assignment of C1 as the previous owner of t0-0.
     */
    @Test
    @Disabled("AbstractStickyAssignor#performReassignments compares the assignment of the previous owner of a partition, which is " +
        "missing when that member does not take part in the reassignment, and fails with NullPointerException")
    public void testStickyPreviousOwnerThatCannotBeReassigned() {
        Map<String, Integer> partitionsPerTopic = Map.of("t0", 2, "t1", 1);
        Map<String, ConsumerPartitionAssignor.Subscription> subscriptions = Map.of(
            "C1", new ConsumerPartitionAssignor.Subscription(List.of("t1"), null,
                List.of(new TopicPartition("t0", 0), new TopicPartition("t1", 0)), 1, Optional.empty()),
            "C2", new ConsumerPartitionAssignor.Subscription(List.of("t0"), null,
                List.of(new TopicPartition("t0", 0), new TopicPartition("t0", 1)), 2, Optional.empty()),
            "C3", new ConsumerPartitionAssignor.Subscription(List.of("t0"), null, List.of(), 2, Optional.empty())
        );
        Map<String, List<TopicPartition>> assignment =
            assertDoesNotThrow(() -> new CooperativeStickyAssignor().assign(partitionsPerTopic, subscriptions));
        assertEquals(List.of(new TopicPartition("t1", 0)), assignment.get("C1"));
    }

    /**
     * The static consumer C2 is alone in a stable classic group and restarts as C3: its JoinGroup
     * without member id replaces the member and writes the group, but the followers lag, so the
     * write stays uncommitted. C4 joins, which completes the join phase with C3: C3 gets the new
     * member id in its JoinGroup response before the write. The write then times out: the
     * coordinator must not fence the consumer that got the member id.
     */
    @Test
    @Disabled("GroupMetadataManager#updateStaticMemberThenRebalanceOrCompleteJoin reverts the replacement of a static member " +
        "when its write fails, after a rebalance gave the new member id in a JoinGroup response: the consumer is fenced")
    public void testStaticReplacementRevertedAfterItsJoinGroupResponse() {
        HeartbeatSimulation sim = simulation("cooperative-sticky", "bidirectional");
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", "instance-2", Set.of("t0"));
        sim.runUntil(10_000);
        assertEquals(allPartitions(), union(c2));
        sim.at(10_000, "crash C2", () -> c2.consumer.crash());
        sim.runUntil(10_100);
        sim.lagReplication(8_000);
        HeartbeatSimulation.Driver c3 = sim.startClassic("C3", "instance-2", Set.of("t0"));
        sim.runUntil(10_500);
        HeartbeatSimulation.Driver c4 = sim.startClassic("C4", null, Set.of("t0"));
        sim.runUntil(40_000);
        finish("testStaticReplacementRevertedAfterItsJoinGroupResponse", sim);
        assertTrue(!c3.consumer.isClosed(), "C3 was fenced: " + c3.consumer);
        assertEquals(allPartitions(), union(c3, c4));
        assertEquals(List.of(), sim.violations());
    }


    /**
     * A classic consumer prepares to rejoin a consumer group whose epoch moved; its auto-commit
     * is slow, and the consumers of the consumer protocol leave meanwhile, so the coordinator
     * converts the group to a classic group of a later generation. The heartbeat and the commit
     * get ILLEGAL_GENERATION, which resets the generation and asks for another preparation, but
     * the consumer sends its JoinGroup once the commit completes. Its application thread polls
     * again once the JoinGroup response arrived: the second preparation handles the response,
     * which makes the consumer the leader, then clears the leadership. The leader then does not
     * rejoin when its topic gets more partitions.
     */
    @Test
    @Disabled("A response that resets the generation while ConsumerCoordinator#onJoinPrepare waits for its auto-commit " +
        "sets needsJoinPrepare again; the next onJoinPrepare clears isLeader after the JoinGroup response set it, so the " +
        "leader does not rejoin when the metadata of its topics changes")
    public void testLeaderForgetsLeadership() {
        HeartbeatSimulation.Params params = HeartbeatSimulation.Params.scripted(Map.of("t0", 4), "auto");
        params.classicAssignors = List.of("range");
        params.migrationPolicy = "bidirectional";
        // The consumers commit before the rebalances only, and refresh their metadata every 5 seconds.
        params.autoCommitIntervalMs = 60_000;
        params.minMetadataMaxAgeMs = 5_000;
        params.maxMetadataMaxAgeMs = 5_000;
        HeartbeatSimulation sim = HeartbeatSimulation.scripted(params);
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3_000);
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(15_000);
        // C3 joins: C2 prepares to rejoin and its commit arrives after C1 and C3 left.
        sim.delayRequest(c2, ApiKeys.OFFSET_COMMIT, request -> true, 2_000);
        HeartbeatSimulation.Driver c3 = sim.start("C3", null, Set.of("t0"));
        sim.runUntil(15_500);
        c1.closeLater(CloseOptions.GroupMembershipOperation.DEFAULT);
        c3.closeLater(CloseOptions.GroupMembershipOperation.DEFAULT);
        // The JoinGroup of C2 arrives after the poll that sends it returns, and the application
        // thread of C2 calls poll again once the response arrived.
        sim.delayRequest(c2, ApiKeys.JOIN_GROUP, request -> {
            c2.pause(300);
            return true;
        }, 150);
        sim.runUntil(25_000);
        assertTrue(sim.classicGroup().isPresent());
        sim.addPartitions("t0", 6);
        sim.runUntil(60_000);
        finish("testLeaderForgetsLeadership", sim);
        Set<TopicPartition> all = new HashSet<>();
        for (int p = 0; p < 6; p++) all.add(new TopicPartition("t0", p));
        assertEquals(all, c2.consumer.assignedPartitions());
        assertEquals(List.of(), sim.violations());
    }
}
