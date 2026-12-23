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
package org.apache.kafka.clients.consumer.internals;

import org.apache.kafka.clients.ClientRequest;
import org.apache.kafka.clients.MockClient;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.SubscriptionPattern;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * A consumer of a group driven step by step by the heartbeat simulation: {@link SimConsumer} for
 * the consumer protocol and {@link SimClassicConsumer} for the classic protocol.
 * <p>
 * The consumer has a background thread, the network thread of the async consumer or the
 * heartbeat thread of the classic consumer, and an application thread that runs the calls of the
 * user. The simulation runs the steps of both on its clock.
 */
public interface SimGroupConsumer {

    /**
     * Hooks into the simulation.
     */
    interface Hooks {
        /** The consumer wakes up its background thread. */
        void wakeupNetworkThread(SimGroupConsumer consumer);

        /** A rebalance callback started (assigned) or completed (revoked, lost). */
        void onCallback(SimGroupConsumer consumer, String method, Set<TopicPartition> partitions);

        /** How long the next user callback runs. */
        long callbackDurationMs(SimGroupConsumer consumer, String method);

        /** How many records poll returns for a fetchable partition. */
        int recordsPerPoll(SimGroupConsumer consumer, TopicPartition partition);

        /**
         * The application thread applies the assignment of a reconciliation that is not current
         * anymore: the member is not reconciling or it rejoined the group since.
         */
        void onStaleAssignmentApplied(SimGroupConsumer consumer, Set<TopicPartition> assigned, Set<TopicPartition> added, String reason);

        /** Poll returned records: the positions after them, by partition. */
        void onRecords(SimGroupConsumer consumer, Map<TopicPartition, Long> positions);

        /** A commit call returned (commitSync) or completed (commitAsync), with an error or not. */
        void onCommitCompleted(SimGroupConsumer consumer, String call, Map<TopicPartition, OffsetAndMetadata> offsets, Throwable error);

        /** The consumer is about to poll its network client. */
        default void beforeClientPoll(SimGroupConsumer consumer) { }

        /** The response of the brokers to a metadata request of the consumer. */
        MetadataResponse metadataResponse(SimGroupConsumer consumer, MetadataRequest.Builder request);

        /**
         * The metadata updater of the client failed on the response to a metadata request: the
         * request stays in progress, so the client sends no other one.
         */
        default void onMetadataUpdateStalled(SimGroupConsumer consumer, MetadataRequest.Builder request,
                                             MetadataResponse response, RuntimeException error) { }

        /** Whether the user code of the rebalance callback about to run throws. */
        default boolean callbackThrows(SimGroupConsumer consumer, String method) {
            return false;
        }

        /** The client went through the mechanism of an issue, named by its kind. */
        default void onClientIssue(SimGroupConsumer consumer, String kind, String detail) { }
    }

    /** The group protocol: consumer or classic. */
    String protocol();

    // Background thread.

    /**
     * Runs the background thread until it waits.
     *
     * @return How long the thread waits before its next run, {@code Long.MAX_VALUE} if it waits to
     *         be woken up, or a negative value to let the simulation pick the delay.
     */
    long backgroundThreadRunOnce();

    MockClient client();

    /**
     * @return The requests sent by the network client since the last call.
     */
    List<ClientRequest> newRequests();

    // Application thread.

    /**
     * Runs one step of the application thread: resumes a wait if it is over, then the current
     * call. Returns true if the call returned.
     */
    boolean applicationThreadStep();

    /** @return True if the application thread is in a call into the consumer. */
    boolean inCall();

    String currentCall();

    /** @return True if the call in progress waits on a future or on the clock. */
    boolean waiting();

    /**
     * @return The time at which the call in progress stops waiting, or a negative value to let
     *         the simulation pick the time of the next step.
     */
    default long wakeupTimeMs() {
        return -1;
    }

    /** A response arrived from a broker: a call blocked in the network client returns. */
    default void responseArrived() { }

    void subscribe(Set<String> topics);

    /** consumer.subscribe(pattern): the client matches the pattern against the topics of its metadata. */
    void subscribe(Pattern pattern);

    /** consumer.subscribe(pattern): the coordinator resolves the pattern, with the consumer protocol only. */
    default void subscribe(SubscriptionPattern pattern) {
        throw new UnsupportedOperationException("The " + protocol() + " protocol does not support SubscriptionPattern");
    }

    void poll(long timeoutMs);

    void commitSync(Optional<Map<TopicPartition, OffsetAndMetadata>> offsets, long timeoutMs);

    void commitAsync(Optional<Map<TopicPartition, OffsetAndMetadata>> offsets);

    void unsubscribe();

    /** consumer.assign(partitions): manual assignment, with the consumer protocol only. */
    default void assign(Set<TopicPartition> partitions) {
        throw new UnsupportedOperationException("The simulation assigns partitions manually with the consumer protocol only");
    }

    /** consumer.wakeup(), from another thread of the application. */
    default void wakeup() { }

    /**
     * Thread#interrupt of the application thread, from another thread of the application.
     *
     * @return True if a call blocked on a future throws InterruptException.
     */
    default boolean interrupt() {
        return false;
    }

    void close(CloseOptions.GroupMembershipOperation membershipOperation, long timeoutMs);

    /** The process stops: no more requests or callbacks. */
    void crash();

    /** The simulation ends: the threads of the consumer stop. */
    default void shutdown() { }

    // Observations.

    String name();

    boolean isClosed();

    /** @return The member id, empty until the coordinator gives one to a classic member. */
    String memberId();

    Optional<String> instanceId();

    /** @return The member epoch, or the generation of a classic member; zero or less outside the group. */
    int memberEpoch();

    /** @return True if the member is stable in the group. */
    boolean isStable();

    /** @return True if the member failed fatally and does not rejoin. */
    boolean isFatal();

    String stateName();

    Set<TopicPartition> assignedPartitions();

    Set<TopicPartition> ownedByCallbacks();

    Set<String> subscription();

    /** @return True if the application assigned the partitions of the consumer with assign(). */
    default boolean manuallyAssigned() {
        return false;
    }

    /** @return True if a metadata request of the client never completed: it sends no other one. */
    boolean metadataStalled();

    /** @return The assigned partitions without a fetch position. */
    Set<TopicPartition> partitionsWithoutPosition();

    /** @return The topic id, the leader and the last seen leader epoch of the partition in the metadata of the client. */
    String describeMetadata(TopicPartition partition);

    /** @return True if the metadata of the client knows the leader of the partition. */
    boolean leaderKnown(TopicPartition partition);

    /** @return The number of partitions of the topic in the metadata of the client, 0 if it does not know the topic. */
    int partitionCount(String topic);

    /** @return The last leader epoch of the partition that the metadata of the client saw. */
    Optional<Integer> lastSeenLeaderEpoch(TopicPartition partition);

    /** @return The errors thrown to the application since the last call. */
    List<String> drainErrors();

    String networkState();
}
