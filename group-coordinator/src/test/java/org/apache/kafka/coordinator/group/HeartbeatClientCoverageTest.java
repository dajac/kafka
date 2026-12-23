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

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.ConsumerGroupHeartbeatRequest;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroup;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Scripted scenarios of the client features of the heartbeat simulation: server assignors per
 * member, racks, topic changes and pattern subscriptions.
 */
public class HeartbeatClientCoverageTest {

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
        if (simulation == null) return;
        simulation.shutdown();
        if (Boolean.getBoolean("heartbeat.sim.verbose") || !simulation.violations().isEmpty()) {
            System.out.println("=== " + testName);
            simulation.trace().forEach(System.out::println);
            simulation.violations().forEach(System.out::println);
        }
    }

    private HeartbeatSimulation simulation(Map<String, Integer> topics) {
        simulation = HeartbeatSimulation.scripted(HeartbeatSimulation.Params.scripted(topics));
        return simulation;
    }

    private HeartbeatSimulation simulation(Map<String, Integer> topics, String commitMode) {
        simulation = HeartbeatSimulation.scripted(HeartbeatSimulation.Params.scripted(topics, commitMode));
        return simulation;
    }

    private List<String> violations(String kind) {
        return simulation.violations().stream().filter(v -> v.contains("] " + kind + ":")).toList();
    }

    private boolean traced(String... parts) {
        return simulation.trace().stream().anyMatch(line -> {
            for (String part : parts) {
                if (!line.contains(part)) return false;
            }
            return true;
        });
    }

    private static Set<String> names(Set<TopicPartition> partitions) {
        return partitions.stream().map(TopicPartition::toString).collect(Collectors.toCollection(TreeSet::new));
    }

    private ConsumerGroup group() {
        return simulation.group().orElseThrow();
    }

    private static Map<String, Object> remoteAssignor(String assignor) {
        return Map.of(ConsumerConfig.GROUP_REMOTE_ASSIGNOR_CONFIG, assignor);
    }

    private static HeartbeatSimulation.ClientSubscription re2j(String pattern) {
        return HeartbeatSimulation.ClientSubscription.pattern(pattern, true);
    }

    private static HeartbeatSimulation.ClientSubscription javaPattern(String pattern) {
        return HeartbeatSimulation.ClientSubscription.pattern(pattern, false);
    }

    private static Set<String> partitions(String topic, int count) {
        Set<String> partitions = new TreeSet<>();
        for (int p = 0; p < count; p++) partitions.add(topic + "-" + p);
        return partitions;
    }

    private static Set<String> union(HeartbeatSimulation.Driver... drivers) {
        Set<String> all = new TreeSet<>();
        for (HeartbeatSimulation.Driver d : drivers) all.addAll(names(d.consumer.assignedPartitions()));
        return all;
    }

    /**
     * The group uses the server assignor that most of its members prefer, or the default one
     * (range in the scripted scenarios) if none has a preference, and recomputes its target
     * assignment when the preferred assignor changes.
     */
    @Test
    public void testGroupSwitchesToTheAssignorThatMostMembersPrefer() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 6));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3_000);
        assertEquals(Optional.empty(), group().preferredServerAssignor());

        HeartbeatSimulation.Driver c2 = start("C2", "uniform");
        sim.runUntil(5_000);
        HeartbeatSimulation.Driver c3 = start("C3", "uniform");
        sim.runUntil(10_000);
        assertEquals(Optional.of("uniform"), group().preferredServerAssignor());
        int epoch = group().groupEpoch();

        // Three members that prefer range join, one at a time: range wins with the third.
        HeartbeatSimulation.Driver c4 = start("C4", "range");
        sim.runUntil(13_000);
        HeartbeatSimulation.Driver c5 = start("C5", "range");
        sim.runUntil(16_000);
        assertEquals(Optional.of("uniform"), group().preferredServerAssignor());
        HeartbeatSimulation.Driver c6 = start("C6", "range");
        sim.runUntil(30_000);
        assertEquals(Optional.of("range"), group().preferredServerAssignor());
        assertTrue(group().groupEpoch() > epoch);
        sim.checkConvergenceNow();
        assertEquals(partitions("t0", 6), union(c1, c2, c3, c4, c5, c6));
        assertEquals(List.of(), sim.violations());
    }

    private HeartbeatSimulation.Driver start(String name, String remoteAssignor) {
        return simulation.start(name, null, HeartbeatSimulation.ClientSubscription.topics(Set.of("t0")), "consumer",
            remoteAssignor(remoteAssignor));
    }

    /**
     * Two members prefer two different assignors: the tie gives the group one assignor, and a
     * heartbeat of a member that does not change its assignor does not bump the group epoch.
     */
    @Test
    @Disabled("ConsumerGroup#computePreferredServerAssignor breaks a tie by the iteration order of a HashMap copy in which the " +
        "member's assignor was removed and added back, unlike ConsumerGroup#preferredServerAssignor: every heartbeat of the " +
        "uniform member bumps the group epoch (preferred-assignor-tie)")
    public void testTieBetweenAssignorsDoesNotBumpTheGroupEpoch() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 4));
        HeartbeatSimulation.Driver c1 = start("C1", "uniform");
        HeartbeatSimulation.Driver c2 = start("C2", "range");
        sim.runUntil(10_000);
        int epoch = group().groupEpoch();
        sim.runUntil(20_000);
        assertEquals(epoch, group().groupEpoch());
        assertEquals(partitions("t0", 4), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A topic with assigned partitions is deleted: the members release its partitions, the
     * group converges on the other topic, and the offsets of the topic are deleted.
     */
    @Test
    public void testTopicDeletionReleasesItsPartitions() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2, "t1", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0", "t1"));
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0", "t1"));
        sim.runUntil(5_000);
        assertEquals(new TreeSet<>(Set.of("t0-0", "t0-1", "t1-0", "t1-1")), union(c1, c2));

        sim.deleteTopic("t1");
        sim.runUntil(15_000);
        sim.checkConvergenceNow();
        assertEquals(partitions("t0", 2), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A topic gains partitions: the consumer group assigns them, and a classic group rebalances
     * once its leader sees them in its metadata.
     */
    @Test
    public void testPartitionGrowth() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0"));
        sim.runUntil(5_000);
        sim.addPartitions("t0", 5);
        sim.runUntil(15_000);
        sim.checkConvergenceNow();
        assertEquals(partitions("t0", 5), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    @Test
    public void testPartitionGrowthInClassicGroup() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        Map<String, Object> configs = Map.of(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 5000);
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, HeartbeatSimulation.ClientSubscription.topics(Set.of("t0")), "classic", configs);
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, HeartbeatSimulation.ClientSubscription.topics(Set.of("t0")), "classic", configs);
        sim.runUntil(10_000);
        sim.addPartitions("t0", 5);
        sim.runUntil(30_000);
        sim.checkConvergenceNow();
        assertTrue(sim.classicGroup().isPresent());
        assertEquals(partitions("t0", 5), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A topic that matches the SubscriptionPattern of a member is created: the coordinator
     * resolves the pattern again on a heartbeat of the group, at least ten seconds after the
     * previous resolution, and assigns the topic.
     */
    @Test
    public void testSubscriptionPatternResolvedAfterTopicCreation() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, re2j("t[0-9]"), "consumer", Map.of());
        sim.runUntil(5_000);
        assertEquals(partitions("t0", 2), union(c1));

        sim.createTopic("t1", 2);
        sim.runUntil(25_000);
        sim.checkConvergenceNow();
        Set<String> expected = new TreeSet<>(partitions("t0", 2));
        expected.addAll(partitions("t1", 2));
        assertEquals(expected, union(c1));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A classic member subscribed to a java.util.regex.Pattern shares a consumer group with a
     * member subscribed to a SubscriptionPattern: the classic member sees a new topic when its
     * metadata expires and joins again with it.
     */
    @Test
    public void testClassicPatternInConsumerGroupAfterTopicCreation() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, re2j("t[0-9]"), "consumer", Map.of());
        sim.runUntil(3_000);
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, javaPattern("t[0-9]"), "classic",
            Map.of(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 5000));
        sim.runUntil(10_000);
        assertTrue(sim.group().isPresent());

        sim.createTopic("t1", 2);
        sim.runUntil(40_000);
        sim.checkConvergenceNow();
        Set<String> expected = new TreeSet<>(partitions("t0", 2));
        expected.addAll(partitions("t1", 2));
        assertEquals(expected, union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A member leaves a homogeneous group, which bumps the group epoch, and joins again with a
     * pattern that the coordinator did not resolve yet, before the target assignment is
     * computed: the new target assignment is computed with the subscriptions of the members.
     */
    @Test
    @Disabled("GroupMetadataManager#consumerGroupHeartbeat computes the pending target assignment with the subscription type " +
        "of the group before the heartbeat when the heartbeat does not bump the group epoch: the homogeneous assignment gives the " +
        "partitions to the member of the unresolved pattern, or to nobody (stale-subscription-type)")
    public void testMemberJoinsWithUnresolvedPatternWhileAssignmentIsPending() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 3));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0"));
        sim.runUntil(10_000);
        assertEquals(3, c1.consumer.assignedPartitions().size() + c2.consumer.assignedPartitions().size());

        // C2 leaves, then joins again with a pattern that matches no topic, before C1 heartbeats.
        sim.delayRequest(c1, ApiKeys.CONSUMER_GROUP_HEARTBEAT, request -> true, 1000);
        c2.unsubscribeLater();
        c2.actions.add(() -> c2.subscribe(re2j("t1")));
        sim.runUntil(10_300);
        assertEquals(group().groupEpoch(), group().assignmentEpoch());

        sim.runUntil(40_000);
        sim.checkConvergenceNow();
        assertEquals(partitions("t0", 3), union(c1));
        assertEquals(Set.of(), union(c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A static member subscribed to a SubscriptionPattern leaves the group with epoch -2, then
     * joins again subscribed to topic names: it is no longer subscribed to the pattern.
     */
    @Test
    @Disabled("A join does not carry a regex when the client has none, and the coordinator keeps the regex of the static member " +
        "that left with epoch -2 (or that it replaces): the member is assigned partitions that its client does not subscribe to " +
        "(join-keeps-regex)")
    public void testStaticMemberRejoinsWithTopicNamesAfterPattern() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2, "t1", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", "instance-1", re2j("t1"), "consumer", Map.of());
        sim.runUntil(5_000);
        assertEquals(partitions("t1", 2), union(c1));

        c1.unsubscribeLater();
        sim.runUntil(6_000);
        c1.subscribeLater(Set.of("t0"));
        sim.runUntil(20_000);
        sim.checkConvergenceNow();
        assertEquals(null, group().members().get(c1.consumer.memberId()).subscribedTopicRegex());
        assertEquals(partitions("t0", 2), union(c1));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A consumer subscribed to a SubscriptionPattern asks for the metadata of its assigned
     * topics by topic id. Once one of them is deleted, it still refreshes its metadata and gets
     * a topic created later.
     */
    @Test
    @Disabled("KAFKA-21309: NetworkClient fails on the UNKNOWN_TOPIC_ID topic without a name in the metadata response, " +
        "and the client never sends another metadata request (metadata-stall-unknown-topic-id)")
    public void testSubscriptionPatternAfterAssignedTopicDeletion() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2, "t1", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, re2j("t[0-9]"), "consumer",
            Map.of(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 5000));
        sim.runUntil(5_000);
        sim.deleteTopic("t1");
        sim.runUntil(10_000);
        sim.createTopic("t2", 2);
        sim.runUntil(40_000);
        sim.checkConvergenceNow();
        Set<String> expected = new TreeSet<>(partitions("t0", 2));
        expected.addAll(partitions("t2", 2));
        assertEquals(expected, union(c1));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * Classic consumers with the cooperative-sticky assignor, three of them subscribed to a
     * pattern that matches no topic: the leader assigns the topic to the fourth one only.
     */
    @Test
    @Disabled("AbstractStickyAssignor#allSubscriptionsEqual does not compare the empty subscriptions that come first: the " +
        "leader assigns the topic to the members that do not subscribe to it, which join again forever " +
        "(classic-assignment-not-subscribed)")
    public void testClassicLeaderAssignsOnlySubscribedTopics() {
        HeartbeatSimulation.Params params = HeartbeatSimulation.Params.scripted(Map.of("t0", 4));
        params.classicAssignors = List.of("cooperative-sticky");
        simulation = HeartbeatSimulation.scripted(params);
        HeartbeatSimulation sim = simulation;
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, javaPattern("t9"), "classic", Map.of());
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, javaPattern("t9"), "classic", Map.of());
        HeartbeatSimulation.Driver c3 = sim.start("C3", null, javaPattern("t9"), "classic", Map.of());
        HeartbeatSimulation.Driver c4 = sim.start("C4", null, HeartbeatSimulation.ClientSubscription.topics(Set.of("t0")), "classic", Map.of());
        sim.runUntil(20_000);
        sim.checkConvergenceNow();
        assertTrue(sim.classicGroup().isPresent());
        assertEquals(Set.of(), union(c1, c2, c3));
        assertEquals(partitions("t0", 4), union(c4));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * Two classic consumers with the cooperative-sticky assignor share a topic of six partitions,
     * the second one holding the upper half, when the topic is deleted and created again with
     * three partitions: the leader assigns the three partitions of the new topic.
     */
    @Test
    @Disabled("AbstractStickyAssignor takes the partitions t0-3 to t0-5 that the second consumer reports as owned although " +
        "the topic has three partitions: the constrained assignment fails with IllegalStateException \"No more unfilled " +
        "consumers to be assigned\" on every leader (sticky-owned-partition-past-partition-count)")
    public void testStickyLeaderAfterTopicRecreatedWithFewerPartitions() {
        HeartbeatSimulation.Params params = HeartbeatSimulation.Params.scripted(Map.of("t0", 6));
        params.classicAssignors = List.of("cooperative-sticky");
        simulation = HeartbeatSimulation.scripted(params);
        HeartbeatSimulation sim = simulation;
        Map<String, Object> configs = Map.of(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 5000);
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, HeartbeatSimulation.ClientSubscription.topics(Set.of("t0")), "classic", configs);
        sim.runUntil(10_000);
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, HeartbeatSimulation.ClientSubscription.topics(Set.of("t0")), "classic", configs);
        sim.runUntil(20_000);
        assertEquals(Set.of("t0-0", "t0-1", "t0-2"), union(c1));
        assertEquals(Set.of("t0-3", "t0-4", "t0-5"), union(c2));

        sim.deleteTopic("t0");
        sim.createTopic("t0", 3);
        sim.runUntil(60_000);
        sim.checkConvergenceNow();
        assertEquals(partitions("t0", 3), union(c1, c2));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A classic consumer drops a topic from its subscription while the other member of the
     * classic group does not poll, and a consumer of the consumer protocol whose pattern matches
     * no topic converts the group during the rebalance: the consumer group assigns the dropped
     * topic to the other member only.
     */
    @Test
    @Disabled("ConsumerGroup#fromClassicGroup takes the subscription of the last JoinGroup of C1 and the assignment of the " +
        "last generation, and nothing bumps the group epoch: the target assignment keeps t1 for C1, which joins again in a " +
        "loop (upgrade-keeps-stale-target)")
    public void testUpgradeDuringRebalanceAfterSubscriptionChange() {
        HeartbeatSimulation.Params params = HeartbeatSimulation.Params.scripted(Map.of("t0", 2, "t1", 2));
        params.classicAssignors = List.of("range");
        simulation = HeartbeatSimulation.scripted(params);
        HeartbeatSimulation sim = simulation;
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, HeartbeatSimulation.ClientSubscription.topics(Set.of("t0", "t1")),
            "classic", Map.of());
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, HeartbeatSimulation.ClientSubscription.topics(Set.of("t0", "t1")),
            "classic", Map.of());
        sim.runUntil(10_000);
        assertEquals(Set.of("t0-0", "t0-1", "t1-0", "t1-1"), union(c1, c2));
        c2.pause(5_000);
        c1.actions.add(() -> c1.subscribe(HeartbeatSimulation.ClientSubscription.topics(Set.of("t0"))));
        sim.runUntil(11_000);
        HeartbeatSimulation.Driver c3 = sim.start("C3", null, javaPattern("t9"), "consumer", Map.of());
        sim.runUntil(60_000);
        sim.checkConvergenceNow();
        assertTrue(sim.group().isPresent());
        assertTrue(union(c1).stream().noneMatch(partition -> partition.startsWith("t1")), "C1 holds " + union(c1));
        assertEquals(Set.of("t0-0", "t0-1", "t1-0", "t1-1"), union(c1, c2, c3));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * The join heartbeat of a member subscribed to a SubscriptionPattern is delayed past the
     * request timeout, and the member joins with a second heartbeat. The member then subscribes
     * to a pattern that matches one more topic, which its next heartbeat sends. When the first
     * join heartbeat reaches the coordinator, the member keeps the subscription of its client:
     * the coordinator assigns the topics of the new pattern.
     */
    @Test
    @Disabled("A join heartbeat processed after the client gave up on it sets the regex of the member back to 't0'; the " +
        "client sends its regex only when it changes, so t1 is never assigned (stale-request-processed)")
    public void testDelayedJoinHeartbeatAfterPatternChange() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2, "t1", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, re2j("t0"), "consumer", Map.of());
        sim.delayRequest(c1, ApiKeys.CONSUMER_GROUP_HEARTBEAT,
            request -> ((ConsumerGroupHeartbeatRequest) request).data().memberEpoch() == 0, 12_000);
        sim.runUntil(6_000);
        assertEquals(partitions("t0", 2), union(c1));

        c1.actions.add(() -> c1.subscribe(re2j("t[01]")));
        sim.runUntil(40_000);
        sim.checkConvergenceNow();
        Set<String> expected = new TreeSet<>(partitions("t0", 2));
        expected.addAll(partitions("t1", 2));
        assertEquals(expected, union(c1));
    }

    /**
     * A topic whose partitions had leader epochs above zero is deleted, created again with fewer
     * partitions, then grows: the consumer finds the leaders of the new partitions and consumes
     * them.
     */
    @Test
    @Disabled("KAFKA-21072: Metadata#updateLatestMetadata keeps the last seen leader epochs of the partitions that the " +
        "response of the new topic id does not list, so the partitions added later look stale (stale-epoch-after-recreation)")
    public void testPartitionsAddedAfterTopicRecreation() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 4));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, HeartbeatSimulation.ClientSubscription.topics(Set.of("t0")), "consumer",
            Map.of(ConsumerConfig.METADATA_MAX_AGE_CONFIG, 5000));
        sim.runUntil(5_000);
        // The leaders of t0-2 and t0-3 move twice: their leader epochs go to 2.
        sim.reassign("t0", 2);
        sim.reassign("t0", 3);
        sim.runUntil(8_000);
        sim.reassign("t0", 2);
        sim.reassign("t0", 3);
        sim.runUntil(15_000);
        assertEquals(partitions("t0", 4), union(c1));

        sim.deleteTopic("t0");
        sim.runUntil(17_000);
        sim.createTopic("t0", 2);
        sim.runUntil(30_000);
        assertEquals(partitions("t0", 2), union(c1));
        sim.addPartitions("t0", 4);
        sim.runUntil(50_000);
        sim.checkConvergenceNow();
        assertEquals(partitions("t0", 4), union(c1));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * A classic consumer commits an offset of t0 and closes; the coordinator moves, and t0 is
     * deleted while the new coordinator loads the log, then created again. A classic consumer
     * that subscribes to the new t0 fetches its committed offsets by name: it gets none, and
     * starts from auto.offset.reset.
     */
    @Test
    @Disabled("GroupCoordinatorService#handleTopicsDeletion does not retry the deletion of the offsets of a deleted topic on a " +
        "coordinator that is loading: a fetch by name returns them for the topic created again with the same name")
    public void testOffsetsOfTopicDeletedDuringLoadAreNotReturnedForTheRecreatedTopic() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.startClassic("C1", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(Set.of("t0-0", "t0-1"), names(c1.consumer.assignedPartitions()));
        c1.commitSyncLater(Map.of(new TopicPartition("t0", 0), 5L));
        sim.runUntil(4000);
        assertTrue(traced("C1 commit epoch", "t0-0=NONE"));
        c1.closeLater(org.apache.kafka.clients.consumer.CloseOptions.GroupMembershipOperation.DEFAULT);
        sim.runUntil(5000);

        sim.at(5000, "failover", () -> sim.failover(1, 0, 2000, true));
        sim.at(5500, "delete t0", () -> sim.deleteTopic("t0"));
        sim.at(8000, "create t0", () -> sim.createTopic("t0", 2));
        sim.at(9000, "start C2", () -> sim.startClassic("C2", null, Set.of("t0")));
        sim.runUntil(15_000);
        assertTrue(traced("the offsets of the deleted topics", "CoordinatorLoadInProgressException"),
            "the deletion of the offsets of t0 fails on the coordinator that loads");
        assertTrue(traced("C2 onPartitionsAssigned"));

        assertEquals(List.of(), violations("deleted-topic-offsets-kept"));
    }

    /**
     * C2, a classic member of the consumer group of C1, holds a partition of t0. t0 is deleted
     * and created again with the same name, and C2 commits an offset of its partition before it
     * joins again. The offset of the deleted topic is not stored for the new one.
     */
    @Test
    @Disabled("ConsumerGroup#validateOffsetCommit accepts any partition at the member epoch: the commit of a partition of a " +
        "deleted topic, which the broker resolves by name to the topic created again, is stored under the new topic")
    public void testCommitOfDeletedTopicIsNotStoredUnderTheRecreatedTopic() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        sim.start("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.startClassic("C2", null, Set.of("t0"));
        sim.runUntil(6000);
        assertEquals(1, c2.consumer.assignedPartitions().size());
        assertTrue(sim.group().isPresent(), "C2 is a classic member of the consumer group");
        TopicPartition held = c2.consumer.assignedPartitions().iterator().next();

        sim.at(6000, "re-create t0", () -> {
            sim.deleteTopic("t0");
            sim.createTopic("t0", 2);
            c2.commitSyncLater(Map.of(held, 5L));
        });
        sim.runUntil(15_000);
        assertTrue(traced("C2 commit epoch", held + "="), "C2 commits after t0 was created again");

        assertEquals(List.of(), violations("commit-of-deleted-topic-stored-under-new-id"));
    }
}
