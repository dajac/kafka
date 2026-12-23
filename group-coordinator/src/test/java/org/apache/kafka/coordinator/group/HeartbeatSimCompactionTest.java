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

import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.classic.ClassicGroup;
import org.apache.kafka.coordinator.group.classic.ClassicGroupMember;
import org.apache.kafka.coordinator.group.modern.MemberState;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroup;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroupMember;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkAssignmentWithEpochs;
import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkTopicAssignmentWithEpochs;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.COMPLETING_REBALANCE;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.PREPARING_REBALANCE;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.STABLE;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reproductions, on the group metadata manager, of what the heartbeat simulation finds: in the
 * loads of a compacted log, and in conversions of groups.
 */
public class HeartbeatSimCompactionTest {

    /**
     * A load that reads an uncleaned segment and then a cleaned one can miss the record that took
     * a partition from member A: the cleaner removed it because a later assignment record of A
     * supersedes it. Member B then owns the partition at a higher epoch, which the replay accepts.
     * The next records of A are the batch that superseded the missing one: its member metadata
     * record, then its assignment. The replay of the member metadata record keeps A's assignment
     * and epoch, and adds A's partitions again at A's epoch, below B's.
     */
    @Disabled("Replaying a member metadata record of a member whose assignment is stale fails the load")
    @Test
    public void testMemberMetadataReplayedAfterTheRecordThatTookAPartitionWasCompacted() {
        String groupId = "group";
        Uuid topicId = Uuid.randomUuid();
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();

        ConsumerGroupMember memberA = new ConsumerGroupMember.Builder("member-a")
            .setState(MemberState.STABLE)
            .setMemberEpoch(11)
            .setPreviousMemberEpoch(10)
            .setSubscribedTopicNames(List.of("foo"))
            .setAssignedPartitions(mkAssignmentWithEpochs(mkTopicAssignmentWithEpochs(topicId, 11, 0)))
            .build();
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupMemberSubscriptionRecord(groupId, memberA));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord(groupId, memberA));

        // The record that took partition 0 from member A at epoch 12 is missing.
        // Member B owns partition 0 at epoch 12.
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord(groupId,
            new ConsumerGroupMember.Builder("member-b")
                .setState(MemberState.STABLE)
                .setMemberEpoch(12)
                .setPreviousMemberEpoch(11)
                .setAssignedPartitions(mkAssignmentWithEpochs(mkTopicAssignmentWithEpochs(topicId, 12, 0)))
                .build()));

        // Member A changes its subscription: its member metadata record precedes its assignment.
        ConsumerGroupMember updatedA = new ConsumerGroupMember.Builder(memberA)
            .setSubscribedTopicNames(List.of("foo", "bar"))
            .build();
        assertDoesNotThrow(() -> context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupMemberSubscriptionRecord(groupId, updatedA)));
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupCurrentAssignmentRecord(groupId,
            new ConsumerGroupMember.Builder(updatedA)
                .setMemberEpoch(13)
                .setPreviousMemberEpoch(12)
                .setAssignedPartitions(mkAssignmentWithEpochs(mkTopicAssignmentWithEpochs(topicId, 13, 1)))
                .build()));

        ConsumerGroup group = context.groupMetadataManager.consumerGroup(groupId);
        assertEquals(12, group.currentPartitionEpoch(topicId, 0));
        assertEquals(13, group.currentPartitionEpoch(topicId, 1));
        assertEquals(Set.of("member-a", "member-b"), group.members().keySet());
    }

    /**
     * A classic member rejoins an empty consumer group with its member id. The join converts the
     * group: it removes the group from the state and adds its tombstones to the records. Then the
     * member is unknown, so the join fails with UNKNOWN_MEMBER_ID and returns no records. The group
     * is gone from the state while its records stay in the log: the next load brings it back.
     */
    @Disabled("A classic JoinGroup with a member id removes an empty consumer group without writing its tombstones")
    @Test
    public void testClassicJoinWithMemberIdToEmptyConsumerGroup() throws Exception {
        String groupId = "group";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder().build();
        context.replay(GroupCoordinatorRecordHelpers.newConsumerGroupEpochRecord(groupId, 5, 0));
        assertTrue(context.groupMetadataManager.consumerGroup(groupId).isEmpty());

        GroupMetadataManagerTestContext.JoinResult result = context.sendClassicGroupJoin(
            new GroupMetadataManagerTestContext.JoinGroupRequestBuilder()
                .withGroupId(groupId)
                .withMemberId("classic-member")
                .withDefaultProtocolTypeAndProtocols()
                .build(),
            true
        );

        assertEquals(Errors.UNKNOWN_MEMBER_ID.code(), result.joinFuture.get().errorCode());
        // The group stays, or its tombstones are written.
        boolean groupKept = context.groupMetadataManager.maybeGroup(groupId, Long.MAX_VALUE) != null;
        assertTrue(groupKept || !result.records.isEmpty(), "The group was removed without its tombstones");
    }

    /**
     * The leader of a classic group assigned a partition to two members, which the classic
     * protocol accepts (the eager sticky assignor does after a topic is re-created with fewer
     * partitions). A member of the consumer protocol joins and upgrades the group:
     * ConsumerGroup#fromClassicGroup gives every member its classic assignment at the generation
     * of the group, and addPartitionEpochs fails on the second owner of the partition.
     */
    @Disabled("ConsumerGroup#fromClassicGroup fails with IllegalStateException on a classic assignment that gives a partition " +
        "to two members; the heartbeat that triggers the upgrade gets UNKNOWN_SERVER_ERROR")
    @Test
    public void testUpgradeOfClassicGroupWithPartitionAssignedTwice() {
        String groupId = "group";
        GroupMetadataManagerTestContext context = new GroupMetadataManagerTestContext.Builder()
            .withConfig(GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, ConsumerGroupMigrationPolicy.UPGRADE.toString())
            .withMetadataImage(new MetadataImageBuilder().addTopic(Uuid.randomUuid(), "foo", 2).addRacks().buildCoordinatorMetadataImage())
            .build();
        JoinGroupRequestData.JoinGroupRequestProtocolCollection protocols = new JoinGroupRequestData.JoinGroupRequestProtocolCollection(1);
        protocols.add(new JoinGroupRequestData.JoinGroupRequestProtocol()
            .setName("range")
            .setMetadata(Utils.toArray(ConsumerProtocol.serializeSubscription(new ConsumerPartitionAssignor.Subscription(List.of("foo"))))));
        byte[] assignment = Utils.toArray(ConsumerProtocol.serializeAssignment(new ConsumerPartitionAssignor.Assignment(List.of(
            new TopicPartition("foo", 0)))));

        // Both members of the stable classic group have foo-0.
        ClassicGroup group = context.createClassicGroup(groupId);
        group.setProtocolName(Optional.of("range"));
        for (String memberId : List.of("member-1", "member-2")) {
            group.add(new ClassicGroupMember(memberId, Optional.empty(), "client-id", "client-host", 10000, 5000, "consumer", protocols,
                assignment));
        }
        group.transitionTo(PREPARING_REBALANCE);
        group.transitionTo(COMPLETING_REBALANCE);
        group.transitionTo(STABLE);
        context.replay(GroupCoordinatorRecordHelpers.newGroupMetadataRecord(group, Map.of("member-1", assignment, "member-2", assignment)));
        context.commit();

        // The coordinator may refuse the upgrade with an error of the protocol, but not fail.
        try {
            context.consumerGroupHeartbeat(new ConsumerGroupHeartbeatRequestData()
                .setGroupId(groupId)
                .setMemberId(Uuid.randomUuid().toString())
                .setRebalanceTimeoutMs(5000)
                .setSubscribedTopicNames(List.of("foo"))
                .setTopicPartitions(List.of()));
        } catch (ApiException e) {
            // The group stays a classic group.
        }
    }
}
