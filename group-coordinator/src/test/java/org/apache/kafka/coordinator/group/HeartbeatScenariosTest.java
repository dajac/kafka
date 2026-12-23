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
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.internals.MemberState;
import org.apache.kafka.clients.consumer.internals.SimConsumer;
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
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Scripted scenarios of the heartbeat simulation. Each scenario first checks that it reached the
 * situation it describes, then asserts the expected behavior. The scenarios that fail on the
 * current code are disabled, with the issue as the reason.
 */
public class HeartbeatScenariosTest {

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
        if (simulation != null && Boolean.getBoolean("heartbeat.sim.verbose")) {
            System.out.println("=== " + testName);
            simulation.trace().forEach(System.out::println);
            simulation.violations().forEach(System.out::println);
        }
    }

    private HeartbeatSimulation simulation(Map<String, Integer> topics) {
        simulation = HeartbeatSimulation.scripted(HeartbeatSimulation.Params.scripted(topics));
        return simulation;
    }

    private static Set<String> names(Set<TopicPartition> partitions) {
        return partitions.stream().map(TopicPartition::toString).collect(Collectors.toCollection(TreeSet::new));
    }

    private ConsumerGroup group() {
        return simulation.group().orElseThrow();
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

    /** Runs the action once, at the first millisecond between the two times when the condition holds. */
    private static AtomicBoolean whenFirst(HeartbeatSimulation sim, long fromMs, long toMs, BooleanSupplier condition, Runnable action) {
        AtomicBoolean done = new AtomicBoolean();
        for (long t = fromMs; t <= toMs; t++) {
            sim.at(t, "check", () -> {
                if (!done.get() && condition.getAsBoolean()) {
                    done.set(true);
                    action.run();
                }
            });
        }
        return done;
    }

    private static final TopicPartition T0P0 = new TopicPartition("t0", 0);

    /**
     * A dynamic member that closes with REMAIN_IN_GROUP does not send a heartbeat to leave the
     * group: it stays in the group until its session expires.
     */
    @Test
    @Disabled("KAFKA-20516: close(REMAIN_IN_GROUP) of a dynamic member sends a heartbeat to leave the group")
    public void testDynamicMemberClosedWithRemainInGroupStaysInGroup() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(MemberState.STABLE, c1.async.state());
        String memberId = c1.consumer.memberId();

        c1.closeLater(CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP);
        sim.runUntil(4000);
        assertTrue(c1.consumer.isClosed());

        assertEquals(Set.of(memberId), group().members().keySet());
    }

    /**
     * The poll timer of a dynamic member expires while the network thread stalls, and the
     * application closes the consumer with REMAIN_IN_GROUP at that time. The network thread
     * closes the consumer without errors.
     */
    @Test
    @Disabled("KAFKA-21220: close(REMAIN_IN_GROUP) after the poll timer expired fails with an IllegalStateException")
    public void testDynamicMemberClosedWithRemainInGroupWhenPollTimerExpires() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(MemberState.STABLE, c1.async.state());

        // The application processes records for longer than max.poll.interval.ms (10 seconds)
        // then closes the consumer; the network thread stalls around the expiration of the
        // poll timer.
        c1.pause(10_500);
        sim.at(12_900, "C1 network thread stalls", () -> c1.stallNetworkThread(700));
        c1.closeLater(CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP);
        sim.runUntil(20_000);
        assertEquals(List.of(), simulation.violations().stream().filter(v -> v.contains("exception:")).toList());
        assertTrue(c1.consumer.isClosed());
    }

    /**
     * A reconciliation adds a partition in the background while the application processes
     * records. The member leaves the group because its poll timer expires before the
     * application thread applies the assignment. When the application polls again, the
     * partition must not be passed to onPartitionsAssigned without being passed to
     * onPartitionsLost (or onPartitionsRevoked) afterwards.
     */
    @Test
    @Disabled("The assignment of a reconciliation is applied after the member left the group")
    public void testAssignmentOfAbortedReconciliationIsNotApplied() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(1, c1.consumer.assignedPartitions().size());
        assertEquals(1, c2.consumer.assignedPartitions().size());

        // C1 processes records for longer than max.poll.interval.ms while C2 leaves the group.
        c1.pause(12_000);
        sim.at(4000, "C2 closes", () -> c2.closeLater(CloseOptions.GroupMembershipOperation.DEFAULT));
        sim.runUntil(14_000);
        assertEquals(MemberState.STALE, c1.async.state());

        sim.runUntil(20_000);
        assertEquals(MemberState.STABLE, c1.async.state());
        assertEquals(names(c1.consumer.assignedPartitions()), names(c1.consumer.ownedByCallbacks()));
        assertEquals(List.of(), violations("stale-assignment-applied"));
    }

    /**
     * The heartbeat with which a member leaves the group fails to be written. The member is
     * still removed once its session expires, so its partitions go to the other members.
     */
    @Test
    @Disabled("KAFKA-21279: a member whose leave heartbeat fails to be written has no session timer")
    public void testMemberRemovedAfterFailedLeaveHeartbeat() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(2, group().members().size());

        sim.failAppend(request -> request.equals("C2 CONSUMER_GROUP_HEARTBEAT epoch -1"));
        c2.closeLater(CloseOptions.GroupMembershipOperation.DEFAULT);
        sim.runUntil(4000);
        assertTrue(c2.consumer.isClosed());
        assertTrue(sim.trace().stream().anyMatch(line -> line.contains("coordinator append fails for C2")));

        // Three session timeouts later.
        sim.runUntil(22_000);
        assertEquals(Set.of(c1.consumer.memberId()), group().members().keySet());
        assertEquals(Set.of("t0-0", "t0-1"), names(c1.consumer.assignedPartitions()));
    }

    /**
     * The member is fenced while the offset fetch that initializes the positions of its new
     * partitions is in flight. The consumer rejoins the group; poll does not throw.
     */
    @Test
    @Disabled("poll throws when the member is fenced while it fetches committed offsets")
    public void testFencedWhileFetchingCommittedOffsets() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        // All the requests of C1 are lost from the join response to after its session expired.
        sim.partition(c1, 50, 9_000);
        sim.runUntil(20_000);
        assertTrue(sim.trace().stream().anyMatch(line -> line.contains("C1 OFFSET_FETCH is lost")));

        assertEquals(MemberState.STABLE, c1.async.state());
        assertEquals(List.of(), violations("member-error-thrown"));
    }

    /**
     * A reconciliation revokes a partition and the application unsubscribes before the
     * reconciliation applies its assignment. The partition is passed to onPartitionsRevoked
     * once.
     */
    @Test
    @Disabled("unsubscribe releases the partitions revoked by a reconciliation in progress again")
    public void testUnsubscribeAfterRevocationOfReconciliation() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(Set.of("t0-0", "t0-1"), names(c1.consumer.assignedPartitions()));

        // C2 joins: C1 revokes one partition in a callback that runs for one second, and the
        // application unsubscribes right after the poll in which the callback ran.
        c1.scriptedCallbackDurationMs = 1000;
        sim.start("C2", null, Set.of("t0"));
        sim.at(3500, "C1 unsubscribes", c1::unsubscribeLater);
        sim.runUntil(8000);
        assertEquals("onPartitionsAssigned [t0-0, t0-1]", c1.callbacks.get(0));
        assertTrue(c1.callbacks.get(1).matches("onPartitionsRevoked \\[t0-[01]\\]"), "C1 callbacks: " + c1.callbacks);

        assertEquals(List.of(), violations("callback-released-unowned"));
    }

    /**
     * The application unsubscribes, which revokes the partitions, then closes the consumer.
     * Close does not invoke onPartitionsLost for the partitions revoked by unsubscribe.
     */
    @Test
    @Disabled("close after unsubscribe calls onPartitionsLost for the partitions revoked by unsubscribe")
    public void testCloseAfterUnsubscribe() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(Set.of("t0-0", "t0-1"), names(c1.consumer.assignedPartitions()));

        c1.unsubscribeLater();
        sim.runUntil(4000);
        assertEquals(List.of("onPartitionsAssigned [t0-0, t0-1]", "onPartitionsRevoked [t0-0, t0-1]"), c1.callbacks);

        c1.closeLater(CloseOptions.GroupMembershipOperation.DEFAULT);
        sim.runUntil(5000);
        assertTrue(c1.consumer.isClosed());

        assertEquals(List.of("onPartitionsAssigned [t0-0, t0-1]", "onPartitionsRevoked [t0-0, t0-1]"), c1.callbacks);
    }

    /**
     * The join heartbeat of a member is delayed past the request timeout. The member joins with
     * a second heartbeat and gets both partitions. When the first heartbeat reaches the
     * coordinator, the member is revoking one partition for a new member; the partition is not
     * given to the new member before the first one revoked it.
     */
    @Test
    @Disabled("A join heartbeat processed after the client gave up on it releases partitions the member owns")
    public void testDelayedJoinHeartbeat() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.delayRequest(c1, ApiKeys.CONSUMER_GROUP_HEARTBEAT,
            request -> ((ConsumerGroupHeartbeatRequest) request).data().memberEpoch() == 0, 7000);
        sim.runUntil(6000);
        assertEquals(Set.of("t0-0", "t0-1"), names(c1.consumer.assignedPartitions()));

        // C2 joins while C1 processes records, so C1 has not revoked the partition of C2 when
        // the delayed heartbeat arrives.
        c1.pause(4000);
        sim.start("C2", null, Set.of("t0"));
        sim.runUntil(12_000);
        assertTrue(sim.trace().stream().anyMatch(line -> line.contains("C2 onPartitionsAssigned [t0-0]")),
            "C2 gets t0-0 while C1 owns it");

        assertEquals(List.of(), violations("released-by-stale-join"));
    }

    /**
     * The member rejoins after unsubscribing and its join heartbeat is delayed past the request
     * timeout. The second join heartbeat gets no partition because the other member still owns
     * the one it should get. When the first join heartbeat reaches the coordinator, that
     * partition is free and the coordinator assigns it at the same member epoch. The member
     * still gets the partition.
     */
    @Test
    @Disabled("A partition assigned in the response to a heartbeat the client gave up on is not consumed")
    public void testDelayedJoinHeartbeatAfterPartitionReleased() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.at(1500, "start C2", () -> sim.start("C2", null, Set.of("t0")));
        sim.at(4000, "C1 unsubscribes", c1::unsubscribeLater);
        sim.at(6000, "C1 subscribes", () -> c1.subscribeLater(Set.of("t0")));
        AtomicInteger joins = new AtomicInteger();
        sim.delayRequest(c1, ApiKeys.CONSUMER_GROUP_HEARTBEAT,
            request -> ((ConsumerGroupHeartbeatRequest) request).data().memberEpoch() == 0 && joins.incrementAndGet() == 2, 6000);
        sim.runUntil(40_000);
        assertTrue(sim.trace().stream().anyMatch(line -> line.contains("C1 CONSUMER_GROUP_HEARTBEAT is delayed by 6000 ms")));

        // Both members are stable and the partitions that the coordinator assigns to C1 are the
        // ones that C1 consumes.
        var member = group().members().get(c1.consumer.memberId());
        assertEquals(org.apache.kafka.coordinator.group.modern.MemberState.STABLE, member.state());
        assertEquals(MemberState.STABLE, c1.async.state());
        Set<String> assigned = new TreeSet<>();
        member.assignedPartitions().forEach((topicId, partitions) -> partitions.keySet().forEach(p -> assigned.add("t0-" + p)));
        assertEquals(assigned, names(c1.consumer.assignedPartitions()));
    }

    /**
     * A partition moves from C1 to C2. Afterwards, the application of C1 commits an offset of the
     * partition that it processed before the revocation, at its current member epoch. The
     * coordinator rejects the commit because C1 does not own the partition anymore.
     */
    @Test
    @Disabled("The coordinator accepts commits at the member epoch for partitions the member does not own")
    public void testCommitOfRevokedPartition() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(Set.of("t0-0", "t0-1"), names(c1.consumer.assignedPartitions()));

        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0"));
        sim.runUntil(6000);
        assertEquals(1, c2.consumer.assignedPartitions().size());
        TopicPartition moved = c2.consumer.assignedPartitions().iterator().next();
        assertEquals(c1.consumer.memberEpoch(), group().members().get(c1.consumer.memberId()).memberEpoch());

        c1.commitSyncLater(Map.of(moved, 1L));
        sim.runUntil(7000);
        assertTrue(sim.trace().stream().anyMatch(line -> line.contains("C1 commit epoch")));

        assertEquals(List.of(), violations("commit-not-owned"));
    }

    /**
     * C1 processes records for longer than max.poll.interval.ms and C2 joins. The coordinator
     * thread stalls just before the poll timer of C1 expires: a heartbeat of C1, which gets the
     * new assignment, waits in the queue, the client sends the leave heartbeat of the expired
     * poll timer, and rejoins when its application polls again. The response of the earlier
     * heartbeat arrives while C1 joins: it must not take its epoch and its assignment.
     */
    @Test
    @Disabled("AbstractHeartbeatRequestManager#poll sends the leave heartbeat of an expired poll timer while a heartbeat is " +
        "in flight, and AbstractMembershipManager#onHeartbeatSuccess applies the response of that heartbeat to the joining member")
    public void testHeartbeatResponseAfterLeaveOfExpiredPollTimer() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(Set.of("t0-0", "t0-1"), names(c1.consumer.assignedPartitions()));
        c1.pause(10_600);
        sim.at(12_500, "start C2", () -> sim.start("C2", null, Set.of("t0")));
        sim.at(12_600, "stall", () -> sim.stallCoordinator(1_800));
        sim.runUntil(30_000);
        assertEquals(List.of(), violations("heartbeat-response-applied-after-leave"));
        assertEquals(List.of(), sim.violations());
    }

    /**
     * C1 is the only member and processes records for longer than max.poll.interval.ms: its member
     * leaves the group, which becomes empty. The application then commits an offset that it
     * processed. The consumer is not a member of the group any more, so the commit is rejected.
     */
    @Test
    @Disabled("CommitRequestManager sends a commit of a member that left the group with the member id and no epoch (-1), and an " +
        "empty consumer group accepts it as a commit from outside the group")
    public void testCommitAfterTheMemberLeftTheGroupIsRejected() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(MemberState.STABLE, c1.async.state());

        c1.pause(11_000);
        c1.commitSyncLater(Map.of(T0P0, 5L));
        sim.runUntil(15_000);
        assertTrue(traced("C1 HB epoch -1"), "the poll timer of C1 expired and its member left the group");
        assertTrue(traced("C1 commit epoch -1"), "C1 commits with no epoch");

        assertFalse(traced("C1 commit epoch -1 t0-0=NONE"), "the coordinator accepts the commit of a consumer out of the group");
        assertEquals(List.of(), violations("commit-without-epoch-accepted"));
    }

    /**
     * The poll timer of C1 expires while the application processes records, then the application
     * closes the consumer. The member left the group, so close() calls onPartitionsLost, as the
     * classic consumer does.
     */
    @Test
    @Disabled("AsyncKafkaConsumer#updateGroupMetadata ignores the empty epoch of a member that went stale: close() calls " +
        "onPartitionsRevoked instead of onPartitionsLost")
    public void testCloseAfterThePollTimerExpiredCallsOnPartitionsLost() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(List.of("onPartitionsAssigned [t0-0, t0-1]"), c1.callbacks);

        c1.pause(11_000);
        c1.closeLater(CloseOptions.GroupMembershipOperation.DEFAULT);
        sim.runUntil(16_000);
        assertTrue(traced("C1 HB epoch -1"), "the poll timer of C1 expired and its member left the group");
        assertTrue(c1.consumer.isClosed());

        assertEquals(List.of("onPartitionsAssigned [t0-0, t0-1]", "onPartitionsLost [t0-0, t0-1]"), c1.callbacks);
        assertEquals(List.of(), violations("close-revokes-after-membership-lost"));
    }

    /**
     * The poll timer of C1 expires while the application processes records. The application then
     * unsubscribes and assigns t0-0 manually. The consumer does not join the group again, and poll
     * does not throw.
     */
    @Test
    @Disabled("AbstractMembershipManager#leaveGroup keeps a STALE member STALE: the next poll event makes it join the group with " +
        "the manual assignment, and every poll throws")
    public void testAssignAfterUnsubscribeOfStaleMemberDoesNotJoinTheGroup() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(MemberState.STABLE, c1.async.state());

        c1.pause(11_000);
        c1.unsubscribeLater();
        c1.assignLater(Set.of(T0P0));
        sim.runUntil(20_000);
        assertTrue(traced("C1 HB epoch -1"), "the poll timer of C1 expired and its member left the group");
        assertTrue(traced("C1 assign[t0-0] returned"));

        String memberId = c1.consumer.memberId();
        assertFalse(sim.group().map(g -> g.members().containsKey(memberId)).orElse(false), "C1 joined the group again");
        assertEquals(List.of(), violations("stale-member-rejoins-after-unsubscribe"));
        assertEquals(List.of(), violations("client-error"));
    }

    /**
     * The coordinator fences C1, whose network thread stalls past its session timeout, and the
     * application unsubscribes just before the network thread runs again: the heartbeat of the
     * member that prepares to leave is fenced. unsubscribe() returns with the subscription
     * cleared, and once the application subscribes again, the consumer joins the group.
     */
    @Test
    @Disabled("A fencing while the member is PREPARE_LEAVING completes the leave of unsubscribe() without clearing the " +
        "subscription; the onPartitionsRevoked of the leave runs on a later poll and clears the new subscription")
    public void testUnsubscribeCompletedByFencingClearsTheSubscription() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.start("C2", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(1, c1.consumer.assignedPartitions().size());

        // The network thread runs again once the application thread has called unsubscribe().
        sim.at(3000, "C1 network thread stalls", () -> c1.stallNetworkThread(30_000));
        sim.at(9500, "C1 unsubscribes", c1::unsubscribeLater);
        whenFirst(sim, 9500, 12_000, () -> c1.consumer.currentCall().equals("unsubscribe"), () -> {
            c1.stallNetworkThread(0);
            c1.scheduleNetworkRun(0);
        });
        sim.at(12_000, "C1 subscribes", () -> c1.subscribeLater(Set.of("t0")));
        sim.runUntil(25_000);
        assertTrue(traced("C1 HB epoch", "UNKNOWN_MEMBER_ID"), "the coordinator fenced C1 while it prepared to leave");
        assertTrue(traced("C1 unsubscribe returned"));

        assertEquals(List.of(), violations("unsubscribe-completed-by-fencing"));
        assertEquals(MemberState.STABLE, c1.async.state());
        assertEquals(Set.of("t0"), c1.consumer.subscription());
    }

    /**
     * The application of C1 unsubscribes; its onPartitionsRevoked runs, then the network thread
     * stalls and the application thread is interrupted, so unsubscribe() returns before the leave
     * heartbeat. The application subscribes again and is interrupted again before the network
     * thread handles the subscription. The consumer joins the group again.
     */
    @Test
    @Disabled("AbstractMembershipManager#onConsumerPoll clears the subscription update before it checks that the member is " +
        "UNSUBSCRIBED: a subscribe() that returned early while the member was leaving is lost, and the consumer stays out of the group")
    public void testSubscribeDuringTheLeaveJoinsTheGroup() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"), SimConsumer.Options.DEFAULT, Map.of(), d -> d.interrupts = true);
        sim.runUntil(3000);
        assertEquals(MemberState.STABLE, c1.async.state());

        // The network thread stalls once the member prepares to leave, so it handles the end of
        // the callback, the subscription and the poll event together.
        c1.scriptedCallbackDurationMs = 500;
        sim.at(3000, "C1 unsubscribes", c1::unsubscribeLater);
        whenFirst(sim, 3000, 6000, () -> c1.async.state() == MemberState.PREPARE_LEAVING, () -> c1.stallNetworkThread(1500));
        whenFirst(sim, 3000, 6000, () -> c1.callbacks.size() == 2 && c1.consumer.currentCall().equals("unsubscribe") &&
            c1.consumer.interrupt(), () -> c1.subscribeLater(Set.of("t0")));
        whenFirst(sim, 3000, 6000, () -> c1.consumer.currentCall().startsWith("subscribe") && c1.consumer.interrupt(), () -> { });
        sim.runUntil(20_000);
        assertTrue(traced("C1 unsubscribe: InterruptException"));
        assertTrue(traced("C1 subscribe: InterruptException"));
        assertEquals("onPartitionsRevoked [t0-0, t0-1]", c1.callbacks.get(1));

        assertEquals(List.of(), violations("subscription-update-lost-while-leaving"));
        assertEquals(MemberState.STABLE, c1.async.state());
    }

    /**
     * The join heartbeat of C1 is delayed. C1 unsubscribes before it arrives: its leave heartbeat,
     * delayed too, reaches the coordinator before the join, when the group does not exist. The
     * application is interrupted, so unsubscribe() returns before the response, and subscribes
     * again. The response, GROUP_ID_NOT_FOUND, does not fail the consumer.
     */
    @Test
    @Disabled("The heartbeat manager ignores GROUP_ID_NOT_FOUND only for an UNSUBSCRIBED member: the response to a leave that " +
        "unsubscribe() did not wait for is fatal to the member that joins again")
    public void testLateGroupIdNotFoundForTheLeaveDoesNotFailTheConsumer() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"), SimConsumer.Options.DEFAULT, Map.of(), d -> d.interrupts = true);
        sim.delayRequest(c1, ApiKeys.CONSUMER_GROUP_HEARTBEAT, request -> ((ConsumerGroupHeartbeatRequest) request).data().memberEpoch() == 0, 3000);
        sim.delayRequest(c1, ApiKeys.CONSUMER_GROUP_HEARTBEAT, request -> ((ConsumerGroupHeartbeatRequest) request).data().memberEpoch() == -1, 1000);
        sim.at(500, "C1 unsubscribes", c1::unsubscribeLater);
        sim.at(600, "C1 is interrupted", () -> c1.consumer.interrupt());
        sim.at(700, "C1 subscribes", () -> c1.subscribeLater(Set.of("t0")));
        sim.runUntil(15_000);
        assertTrue(traced("C1 unsubscribe: InterruptException"));
        assertTrue(traced("C1 HB epoch -1", "GROUP_ID_NOT_FOUND"), "the leave reaches the coordinator before the group exists");

        assertEquals(List.of(), violations("late-leave-group-id-not-found-fatal"));
        assertFalse(c1.consumer.isFatal());
        assertEquals(MemberState.STABLE, c1.async.state());
    }

    /**
     * C1 fetches records into its fetch buffer. C2 joins, and C1 must revoke a partition: poll
     * waits for the network thread to check the reconciliation before it returns records. A
     * wakeup() interrupts that wait while the network thread stalls, and the application polls
     * again at once. The second poll does not return records of the partition being revoked.
     */
    @Test
    @Disabled("A wakeup() completes the reconciliation check of the inflight poll event exceptionally and the next poll reuses " +
        "the event: collectFetch skips the revocation barrier and returns records of a partition being revoked")
    public void testWakeupAtTheRevocationBarrierKeepsTheBarrier() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        // One record per poll, of the five that each fetch returns, so that the fetch buffer keeps
        // records of both partitions.
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"), new SimConsumer.Options(true, true),
            Map.of(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1), d -> d.wakeups = true);
        sim.runUntil(3000);
        assertEquals(MemberState.STABLE, c1.async.state());

        // The network thread stalls once C1 has the new target, so that it does not check the
        // reconciliation for the next poll event.
        sim.start("C2", null, Set.of("t0"));
        whenFirst(sim, 3000, 8000, () -> c1.async.state() == MemberState.RECONCILING, () -> c1.stallNetworkThread(300));
        AtomicBoolean woken = whenFirst(sim, 3000, 8000,
            () -> c1.async.waitingAtRevocationBarrier() && c1.async.bufferedPartitions().size() == 2,
            () -> c1.consumer.wakeup());
        sim.runUntil(10_000);
        assertTrue(woken.get(), "C1 waits at the revocation barrier with records of both partitions in its buffer");
        assertTrue(traced("C1 poll: WakeupException"));

        assertEquals(List.of(), violations("wakeup-skips-revocation-barrier"));
    }

    /**
     * The poll timer of C1 expires and the client sends its leave heartbeat, which the network
     * delays past the request timeout; the client rejoins with the same member id meanwhile. The
     * leave, when it arrives, does not remove the member that rejoined.
     */
    @Test
    @Disabled("GroupMetadataManager#consumerGroupLeave has no epoch check: a leave heartbeat that the client gave up on removes " +
        "the member that rejoined since with the same member id")
    public void testDelayedLeaveOfExpiredPollTimerDoesNotRemoveTheRejoinedMember() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(MemberState.STABLE, c1.async.state());

        sim.delayRequest(c1, ApiKeys.CONSUMER_GROUP_HEARTBEAT, request -> ((ConsumerGroupHeartbeatRequest) request).data().memberEpoch() == -1, 7000);
        c1.pause(10_600);
        sim.runUntil(30_000);
        assertTrue(traced("C1 CONSUMER_GROUP_HEARTBEAT is delayed by 7000 ms"));
        assertTrue(traced("C1 HB epoch 0"), "C1 rejoins after its poll timer expired");

        assertEquals(List.of(), violations("late-leave-removes-rejoined-member"));
    }

    /**
     * The application of C1 unsubscribes and is interrupted before the onPartitionsRevoked of the
     * leave runs, so unsubscribe() returns early. It subscribes again: the consumer stays
     * subscribed and joins the group.
     */
    @Test
    @Disabled("A subscribe() after an unsubscribe() that threw before its leave completed: the onPartitionsRevoked of the leave " +
        "runs on the next poll, and AbstractMembershipManager#clearAssignmentAndLeaveGroup clears the new subscription")
    public void testSubscribeAfterInterruptedUnsubscribeStaysSubscribed() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"), SimConsumer.Options.DEFAULT, Map.of(), d -> d.interrupts = true);
        sim.runUntil(3000);
        assertEquals(MemberState.STABLE, c1.async.state());

        sim.at(3000, "C1 unsubscribes", c1::unsubscribeLater);
        whenFirst(sim, 3000, 3200, () -> c1.consumer.currentCall().equals("unsubscribe") && c1.consumer.interrupt(), () -> { });
        sim.at(3300, "C1 subscribes", () -> c1.subscribeLater(Set.of("t0")));
        sim.runUntil(20_000);
        assertTrue(traced("C1 unsubscribe: InterruptException"));
        assertTrue(traced("C1 subscribe[t0] returned"));

        assertEquals(List.of(), violations("subscription-cleared-by-earlier-leave"));
        assertEquals(Set.of("t0"), c1.consumer.subscription());
        assertEquals(MemberState.STABLE, c1.async.state());
    }

    /**
     * The application of C1 subscribes, unsubscribes before it polls, then assigns t0-0 manually
     * and polls. The consumer does not join the group.
     */
    @Test
    @Disabled("AbstractMembershipManager#leaveGroup does not clear the subscription update of a subscribe() that no poll event " +
        "saw: after unsubscribe() and assign(), the first poll makes the member join the group without a subscription")
    public void testAssignAfterSubscribeAndUnsubscribeWithoutPollDoesNotJoinTheGroup() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 2));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        c1.unsubscribeLater();
        c1.assignLater(Set.of(T0P0));
        sim.runUntil(10_000);
        assertTrue(traced("C1 assign[t0-0] returned"));

        assertFalse(traced("C1 HB epoch 0"), "C1 joins the group");
        assertEquals(List.of(), violations("subscription-update-kept-after-unsubscribe"));
        assertEquals(List.of(), violations("client-error"));
    }

    /**
     * C2 unsubscribes and C1 gets its partitions; the onPartitionsAssigned of C1 throws and runs
     * for three seconds, during which C2 subscribes again and gets its partitions back. C1 does
     * not keep the partitions of C2 assigned.
     */
    @Test
    @Disabled("A reconciliation applies its assignment to the subscription state before onPartitionsAssigned; when the callback " +
        "throws, AbstractMembershipManager#revokeAndAssign fails the reconciliation without updating the current assignment or " +
        "reverting the subscription state, and the member keeps partitions that it reports as not owned")
    public void testFailedAssignCallbackDoesNotKeepThePartitions() {
        HeartbeatSimulation sim = simulation(Map.of("t0", 4));
        HeartbeatSimulation.Driver c1 = sim.start("C1", null, Set.of("t0"));
        HeartbeatSimulation.Driver c2 = sim.start("C2", null, Set.of("t0"));
        sim.runUntil(3000);
        assertEquals(2, c1.consumer.assignedPartitions().size());

        c1.throwingCallbacks = true;
        c1.throwingCallbackMethods.add("onPartitionsAssigned");
        c1.scriptedCallbackDurationMs = 3000;
        sim.at(3000, "C2 unsubscribes", c2::unsubscribeLater);
        sim.at(4000, "C2 subscribes", () -> c2.subscribeLater(Set.of("t0")));
        sim.runUntil(20_000);
        assertTrue(traced("C1 onPartitionsAssigned throws"));
        assertEquals(2, c2.consumer.assignedPartitions().size());

        assertEquals(Set.of(), names(c1.consumer.assignedPartitions()).stream()
            .filter(names(c2.consumer.assignedPartitions())::contains).collect(Collectors.toSet()), "C1 and C2 hold the same partitions");
        assertEquals(List.of(), violations("failed-assign-callback-keeps-partitions"));
    }
}
