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

import org.apache.kafka.clients.ClientRequest;
import org.apache.kafka.clients.NodeApiVersions;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.StickyAssignor;
import org.apache.kafka.clients.consumer.SubscriptionPattern;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.clients.consumer.internals.MemberState;
import org.apache.kafka.clients.consumer.internals.SimClassicConsumer;
import org.apache.kafka.clients.consumer.internals.SimConsumer;
import org.apache.kafka.clients.consumer.internals.SimGroupConsumer;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.errors.NotCoordinatorException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatRequestData;
import org.apache.kafka.common.message.ConsumerGroupHeartbeatResponseData;
import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.message.HeartbeatRequestData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.JoinGroupResponseData;
import org.apache.kafka.common.message.LeaveGroupRequestData;
import org.apache.kafka.common.message.LeaveGroupResponseData;
import org.apache.kafka.common.message.ListOffsetsRequestData;
import org.apache.kafka.common.message.ListOffsetsResponseData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.OffsetCommitResponseData;
import org.apache.kafka.common.message.OffsetFetchRequestData;
import org.apache.kafka.common.message.OffsetFetchResponseData;
import org.apache.kafka.common.message.SyncGroupRequestData;
import org.apache.kafka.common.message.SyncGroupResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.ConsumerGroupHeartbeatRequest;
import org.apache.kafka.common.requests.ConsumerGroupHeartbeatResponse;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.FetchResponse;
import org.apache.kafka.common.requests.FindCoordinatorRequest;
import org.apache.kafka.common.requests.FindCoordinatorResponse;
import org.apache.kafka.common.requests.HeartbeatRequest;
import org.apache.kafka.common.requests.HeartbeatResponse;
import org.apache.kafka.common.requests.JoinGroupRequest;
import org.apache.kafka.common.requests.JoinGroupResponse;
import org.apache.kafka.common.requests.LeaveGroupRequest;
import org.apache.kafka.common.requests.LeaveGroupResponse;
import org.apache.kafka.common.requests.ListOffsetsRequest;
import org.apache.kafka.common.requests.ListOffsetsResponse;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.OffsetCommitRequest;
import org.apache.kafka.common.requests.OffsetCommitResponse;
import org.apache.kafka.common.requests.OffsetFetchRequest;
import org.apache.kafka.common.requests.OffsetFetchResponse;
import org.apache.kafka.common.requests.SyncGroupRequest;
import org.apache.kafka.common.requests.SyncGroupResponse;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.group.HeartbeatSimClassicClients.ClassicConfig;
import org.apache.kafka.coordinator.group.HeartbeatSimClassicClients.PartialAssignor;
import org.apache.kafka.coordinator.group.HeartbeatSimClassicClients.UserDataAssignor;
import org.apache.kafka.coordinator.group.api.assignor.PartitionAssignorException;
import org.apache.kafka.coordinator.group.api.assignor.SubscriptionType;
import org.apache.kafka.coordinator.group.classic.ClassicGroup;
import org.apache.kafka.coordinator.group.classic.ClassicGroupMember;
import org.apache.kafka.coordinator.group.classic.ClassicGroupState;
import org.apache.kafka.coordinator.group.modern.Assignment;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroup;
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroupMember;
import org.apache.kafka.coordinator.group.modern.consumer.ResolvedRegularExpression;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * A deterministic simulation of consumers using the consumer group protocol or the classic
 * protocol against the group coordinator. The consumers run the real client code
 * ({@link SimConsumer} and {@link SimClassicConsumer}) and the coordinator the real shard
 * ({@link HeartbeatSimCoordinator}); the simulation owns the clock, the network, the workload
 * and the faults, and checks invariants after every step.
 * <p>
 * The classic consumers join consumer groups, alone or with consumers of the consumer protocol,
 * and classic groups. The migration policy of the coordinator decides whether the group is
 * converted from one type to the other when the protocols of its members change.
 */
public class HeartbeatSimulation {

    static final String GROUP_ID = "group";
    static final int NUM_BROKERS = 3;
    /** The value of group.min.session.timeout.ms. */
    static final int CLASSIC_MIN_SESSION_TIMEOUT_MS = 1000;

    /**
     * The parameters of a run, drawn from the seed.
     */
    public static final class Params {
        String profile;
        Map<String, Integer> topics = new TreeMap<>();
        int initialConsumers;
        int maxConsumers;
        double staticProbability;
        /**
         * auto: enable.auto.commit; manual: the application commits after processing the records
         * of each poll; none: no commits (scripted scenarios commit explicitly).
         */
        String commitMode;
        int autoCommitIntervalMs;
        String assignor;
        /**
         * The group protocols of the consumers: consumer, classic, mixed (both), upgrade (classic
         * consumers restart with the consumer protocol) or downgrade (the reverse).
         */
        String protocols = "consumer";
        /** The probability that a consumer of the first ones, or one that the workload starts, is classic. */
        double initialClassicProbability;
        double startClassicProbability;
        /** The probabilities that a consumer restarts with the other protocol. */
        double toClassicOnRestart;
        double toConsumerOnRestart;
        /** The assignors of the classic consumers, in order of preference, unless they draw their own. */
        List<String> classicAssignors = List.of("range", "cooperative-sticky");
        /**
         * Null if every classic consumer uses classicAssignors. Otherwise each classic consumer
         * draws its assignors when it starts, from the lists that include this protocol (see
         * ASSIGNOR_DRAWS). With franz-go, a classic consumer uses cooperative-sticky only or
         * behaves like franz-go with range first (see Driver#franzGoLike).
         */
        String classicAssignorDraw;
        /** Whether the log cleaner runs on the coordinator partition. */
        boolean compaction = true;
        /** Whether loads that do not change the coordinator check the log. */
        boolean checkLoads = true;
        /** The parameters of the log and the cleaner, drawn by the compaction driver. */
        String compactionParams = "";
        /** The value of group.consumer.migration.policy. */
        String migrationPolicy = "bidirectional";
        int initialRebalanceDelayMs;
        /**
         * Whether the consumers of the consumer protocol draw their group.remote.assignor when
         * they start: unset, uniform or range. Otherwise none sets it.
         */
        boolean remoteAssignors;
        /** The rack of each broker, null for a broker in no rack. */
        List<String> brokerRacks = Arrays.asList(null, null, null);
        /** The probability that a consumer sets client.rack, to the rack of a broker or to another one. */
        double clientRackProbability;
        /** The replication factor of the topics: 1 to the number of brokers. */
        int maxReplicationFactor = NUM_BROKERS;
        boolean randomFirstReplica = true;
        /** The highest leader epoch of the partitions of the topics that exist at the start. */
        int initialMaxLeaderEpoch;
        /**
         * Topic creations, deletions, partition growths and reassignments per second of the
         * faulty phase. The topics are named after TOPIC_NAMES; a deleted topic may be created
         * again with a new id.
         */
        double topicChangePerSecond;
        /**
         * The probability that a consumer subscribes to a pattern: a SubscriptionPattern that the
         * coordinator resolves (consumer protocol), or a java.util.regex.Pattern that the client
         * resolves.
         */
        double patternProbability;
        /** The probability that a consumer of the consumer protocol uses a SubscriptionPattern for its pattern. */
        double re2jProbability;
        /** The bounds of metadata.max.age.ms, drawn per consumer. */
        int minMetadataMaxAgeMs = 3_600_000;
        int maxMetadataMaxAgeMs = 3_600_000;
        /**
         * The session timeout and the heartbeat interval of the consumer groups, and the defaults
         * of the classic consumers. In the random runs, each classic consumer draws its own (see
         * ClassicConfig).
         */
        int sessionTimeoutMs;
        int heartbeatIntervalMs;
        int assignmentIntervalMs;
        /** The max.poll.interval.ms of the consumers of the consumer protocol and the default of the classic ones. */
        int maxPollIntervalMs;
        /** The value of group.max.session.timeout.ms: classic consumers above it get INVALID_SESSION_TIMEOUT. */
        int classicMaxSessionTimeoutMs = 30_000;
        /** The probability that a classic consumer that starts caps the versions of its group requests. */
        double oldClientProbability;
        /** The values of group.max.size and group.consumer.max.size. */
        int classicGroupMaxSize = Integer.MAX_VALUE;
        int consumerGroupMaxSize = Integer.MAX_VALUE;
        int requestTimeoutMs;
        int retryBackoffMs;
        long chaosMs;
        long settleMs;

        // Faults during the chaos phase.
        double slowNetwork;
        double verySlowNetwork;
        double disconnectPerSecond;
        double failoverPerSecond;
        double appendFailure;
        double slowReplication;
        double slowCallback;
        double longProcessingPerSecond;
        // The runtime and the partition of the coordinator, drawn from their own generator.
        /** group.coordinator.append.linger.ms: -1 for the adaptive linger. */
        int appendLingerMs = -1;
        /** max.message.bytes of __consumer_offsets. */
        int maxMessageBytes = HeartbeatSimCoordinator.DEFAULT_MAX_MESSAGE_BYTES;
        /**
         * When positive, max.message.bytes is sized for the writes of the group: this factor of
         * the largest batch without conversion. The conversions of the group may not fit.
         */
        double maxMessageBytesFactor;
        /** offsets.load.buffer.size. */
        int loadBufferSize = GroupCoordinatorConfig.OFFSETS_LOAD_BUFFER_SIZE_DEFAULT;
        /** Faults of the runtime during the chaos phase: stalls of the coordinator thread per second. */
        double stallPerSecond;
        /** The probability that the previous leader keeps serving for a while after a failover. */
        double deposedProbability;
        /** The probability that a failover starts with the failure of the leader's log directory. */
        double logDirFailureProbability;
        // Workload during the chaos phase.
        double crashPerSecond;
        double closePerSecond;
        double startPerSecond;
        double unsubscribePerSecond;
        double changeSubscriptionPerSecond;
        /** An admin deletes the group: every consumer unsubscribes, the group is deleted, they subscribe again. */
        double deleteGroupPerSecond;
        boolean deleteGroupDisabled;
        /*
         * What the applications of the consumers of the consumer protocol do, each drawn per
         * consumer with its probability (see drawApplications):
         * - wakeup: the application calls wakeup() from another thread during some polls;
         * - interrupt: another thread interrupts the application thread during some subscribe()
         *   and unsubscribe() calls, which return early;
         * - shortApiTimeout: default.api.timeout.ms of 200 ms to 2 s instead of 30 s;
         * - throwingCallback: some rebalance callbacks throw during the faulty phase;
         * - manualAssign: the application assigns partitions with assign() after unsubscribe();
         * - noListener: the application subscribes without a rebalance listener;
         * - fetchBuffer: the fetches return records, which poll returns from the fetch buffer;
         * - networkThreadLatency: the network thread handles the events of the application up to
         *   10 ms after they are added, as when it is busy, instead of within 1 ms.
         */
        double wakeupProbability;
        double interruptProbability;
        double shortApiTimeoutProbability;
        double throwingCallbackProbability;
        double manualAssignProbability;
        double noListenerProbability;
        double fetchBufferProbability;
        double networkThreadLatencyProbability;

        static final List<String> PROFILES = List.of("quiet", "workload", "network", "coordinator", "chaos");
        static final List<String> PROTOCOLS = List.of("consumer", "classic", "mixed", "upgrade", "downgrade");
        /**
         * The shared protocol of the lists that the classic consumers draw: range,
         * cooperative-sticky, roundrobin, sticky (eager, user data in the subscription), userdata
         * (a custom assignor that writes user data in its assignments, see UserDataAssignor),
         * partial-sticky (a leader that leaves out the members without partitions, see
         * PartialAssignor), or franz-go.
         */
        static final List<String> ASSIGNOR_DRAWS = List.of(
            "range", "cooperative-sticky", "franz-go", "roundrobin", "sticky", UserDataAssignor.NAME, PartialAssignor.NAME);
        static final List<String> MIGRATION_POLICIES = List.of("bidirectional", "upgrade", "downgrade", "disabled");
        /** The names of the topics that the runs with topic changes create. */
        static final List<String> TOPIC_NAMES = List.of("t0", "t1", "t2", "t3", "t4");
        /** The patterns that the consumers subscribe to, valid for RE2J and java.util.regex. */
        static final List<String> PATTERNS = List.of("t.*", "t[0-2]", "t[1-4]", "t[024]", "t1|t3", "t[3-9]");

        /**
         * Draws the parameters from the random generator. The profile and the commit mode are
         * drawn too unless they are given. The protocols are drawn from their own generator, so
         * that the runs with the consumer protocol only do not depend on them.
         */
        static Params random(
            Random rng,
            Random protocolRng,
            Random runtimeRng,
            Random coverageRng,
            Random applicationRng,
            Optional<String> profile,
            Optional<String> commitMode,
            Optional<String> protocols,
            Set<String> disabled
        ) {
            Params p = new Params();
            p.profile = profile.orElseGet(() -> PROFILES.get(rng.nextInt(PROFILES.size())));
            int numTopics = 1 + rng.nextInt(2);
            for (int i = 0; i < numTopics; i++) {
                p.topics.put("t" + i, 1 + rng.nextInt(6));
            }
            p.initialConsumers = 1 + rng.nextInt(4);
            p.maxConsumers = p.initialConsumers + rng.nextInt(3);
            p.staticProbability = rng.nextInt(3) == 0 ? 0.5 : 0.0;
            String drawnCommitMode = rng.nextBoolean() ? "auto" : "manual";
            p.commitMode = commitMode.orElse(drawnCommitMode);
            p.autoCommitIntervalMs = 500 + rng.nextInt(2000);
            p.assignor = rng.nextBoolean() ? "uniform" : "range";
            p.sessionTimeoutMs = 6000 + rng.nextInt(4) * 1000;
            p.heartbeatIntervalMs = 500 + rng.nextInt(4) * 250;
            p.assignmentIntervalMs = rng.nextBoolean() ? 0 : 1000;
            p.maxPollIntervalMs = 8000 + rng.nextInt(5) * 1000;
            p.requestTimeoutMs = 3000 + rng.nextInt(3) * 1000;
            p.retryBackoffMs = 100;
            p.chaosMs = 60_000 + rng.nextInt(120_000);
            p.settleMs = 60_000;

            if (!p.profile.equals("quiet")) {
                p.drawWorkload(rng);
            }
            p.drawFaults(rng);
            p.drawProtocols(protocolRng, protocols);
            p.drawRuntime(runtimeRng);
            p.drawClientCoverage(coverageRng);
            p.drawApplications(applicationRng);
            disabled.forEach(p::disable);
            return p;
        }

        /**
         * Draws what the applications of the consumers of the consumer protocol do, from their
         * own generator: each behavior is off in half of the runs, and taken by 10% to 40% of the
         * consumers otherwise. The quiet profile has no wakeups, interrupts, throwing callbacks or
         * manual assignments.
         */
        private void drawApplications(Random rng) {
            double[] drawn = new double[8];
            for (int i = 0; i < drawn.length; i++) drawn[i] = rng.nextBoolean() ? 0 : 0.1 + rng.nextDouble() * 0.3;
            boolean workload = !profile.equals("quiet");
            wakeupProbability = workload ? drawn[0] : 0;
            interruptProbability = workload ? drawn[1] : 0;
            shortApiTimeoutProbability = drawn[2];
            throwingCallbackProbability = workload ? drawn[3] : 0;
            manualAssignProbability = workload ? drawn[4] : 0;
            noListenerProbability = drawn[5];
            fetchBufferProbability = drawn[6];
            networkThreadLatencyProbability = drawn[7];
        }

        /**
         * Draws the configuration of the runtime and its faults. In some runs, max.message.bytes
         * is sized for the writes of the group, so that its conversions between group types, about
         * twice as large, may not fit.
         */
        private void drawRuntime(Random rng) {
            int linger = rng.nextInt(10);
            appendLingerMs = linger < 7 ? -1 : linger == 7 ? 0 : 1 + rng.nextInt(20);
            boolean sized = rng.nextInt(10) == 0;
            double factor = 1.2 + rng.nextDouble() * 1.3;
            if (sized) maxMessageBytesFactor = factor;
            if (rng.nextInt(3) == 0) loadBufferSize = 256 + rng.nextInt(4096);
            double stall = rng.nextDouble();
            double deposed = rng.nextDouble();
            double logDirFailure = rng.nextDouble();
            if (profile.equals("coordinator") || profile.equals("chaos")) {
                stallPerSecond = stall * 0.05;
                deposedProbability = deposed * 0.6;
                logDirFailureProbability = logDirFailure * 0.3;
            }
        }

        /**
         * Draws the assignors, the racks, the topic changes and the patterns from their own
         * generator, so that the other draws do not depend on them.
         */
        private void drawClientCoverage(Random rng) {
            remoteAssignors = rng.nextInt(3) > 0;
            switch (rng.nextInt(3)) {
                case 0:
                    brokerRacks = Arrays.asList(null, null, null);
                    break;
                case 1:
                    brokerRacks = List.of("r0", "r1", "r2");
                    break;
                default:
                    brokerRacks = List.of("r0", "r1", "r0");
                    break;
            }
            clientRackProbability = rng.nextInt(3) == 0 ? 0 : rng.nextDouble();
            maxReplicationFactor = 1 + rng.nextInt(NUM_BROKERS);
            initialMaxLeaderEpoch = rng.nextBoolean() ? 0 : rng.nextInt(10);
            if (!profile.equals("quiet") && rng.nextBoolean()) {
                topicChangePerSecond = 0.01 + rng.nextDouble() * 0.05;
            }
            if (rng.nextBoolean()) {
                patternProbability = 0.2 + rng.nextDouble() * 0.6;
                re2jProbability = rng.nextDouble();
            }
            if (topicChangePerSecond > 0 || patternProbability > 0) {
                // The clients see the changes when their metadata expires.
                minMetadataMaxAgeMs = 5000;
                maxMetadataMaxAgeMs = 30_000;
            }
        }

        boolean changesTopics() {
            return topicChangePerSecond > 0;
        }

        /**
         * Without topic changes and patterns, the metadata of the clients expires after an hour
         * again: the refreshes would otherwise make the classic leaders rejoin.
         */
        private void restoreMetadataMaxAge() {
            if (topicChangePerSecond == 0 && patternProbability == 0) {
                minMetadataMaxAgeMs = 3_600_000;
                maxMetadataMaxAgeMs = 3_600_000;
            }
        }

        private void drawProtocols(Random rng, Optional<String> given) {
            // Half of the runs use the consumer protocol only.
            protocols = given.orElseGet(() -> rng.nextBoolean() ? "consumer" : PROTOCOLS.get(1 + rng.nextInt(PROTOCOLS.size() - 1)));
            switch (protocols) {
                case "consumer":
                    return;
                case "classic":
                    initialClassicProbability = 1;
                    startClassicProbability = 1;
                    break;
                case "mixed":
                    initialClassicProbability = 0.5;
                    startClassicProbability = 0.5;
                    toClassicOnRestart = 0.2;
                    toConsumerOnRestart = 0.2;
                    break;
                case "upgrade":
                    initialClassicProbability = 1;
                    startClassicProbability = 0;
                    toConsumerOnRestart = 0.5;
                    break;
                case "downgrade":
                    initialClassicProbability = 0;
                    startClassicProbability = 1;
                    toClassicOnRestart = 0.5;
                    break;
                default:
                    throw new IllegalArgumentException("Unknown protocols " + protocols);
            }
            // The classic consumers draw their own lists, which share one protocol so that they
            // can be in the same group.
            classicAssignorDraw = ASSIGNOR_DRAWS.get(rng.nextInt(ASSIGNOR_DRAWS.size()));
            // A group that only has classic members stays a consumer group unless the policy
            // allows the downgrade, and a classic group stays one unless it allows the upgrade.
            // The policies that forbid a conversion make the consumers that need it fail, so they
            // are drawn less often: 40% bidirectional, 25% upgrade, 20% downgrade, 15% disabled.
            int policy = rng.nextInt(20);
            migrationPolicy = MIGRATION_POLICIES.get(policy < 8 ? 0 : policy < 13 ? 1 : policy < 17 ? 2 : 3);
            initialRebalanceDelayMs = rng.nextBoolean() ? 0 : rng.nextInt(3000);
            drawClassicClients(rng);
        }

        /**
         * Draws the share of older clients among the classic consumers and the limits on the size
         * of the groups.
         */
        private void drawClassicClients(Random rng) {
            oldClientProbability = List.of(0.0, 0.3, 0.7).get(rng.nextInt(3));
            // Some runs cap the size of the groups of each type.
            if (rng.nextInt(5) == 0) classicGroupMaxSize = 2 + rng.nextInt(2);
            if (rng.nextInt(5) == 0) consumerGroupMaxSize = 2 + rng.nextInt(2);
        }

        boolean upgradeEnabled() {
            return migrationPolicy.equals("bidirectional") || migrationPolicy.equals("upgrade");
        }

        boolean usesClassic() {
            return !protocols.equals("consumer");
        }

        private void drawFaults(Random rng) {
            if (profile.equals("network") || profile.equals("chaos")) {
                slowNetwork = rng.nextDouble() * 0.1;
                verySlowNetwork = rng.nextDouble() * 0.01;
                disconnectPerSecond = rng.nextDouble() * 0.05;
            }
            if (profile.equals("coordinator") || profile.equals("chaos")) {
                failoverPerSecond = rng.nextDouble() * 0.03;
                appendFailure = rng.nextDouble() * 0.05;
                slowReplication = rng.nextDouble() * 0.05;
            }
        }

        private void drawWorkload(Random rng) {
            crashPerSecond = 0.01 + rng.nextDouble() * 0.03;
            closePerSecond = 0.01 + rng.nextDouble() * 0.03;
            startPerSecond = 0.02 + rng.nextDouble() * 0.05;
            unsubscribePerSecond = rng.nextDouble() * 0.03;
            changeSubscriptionPerSecond = topics.size() > 1 ? rng.nextDouble() * 0.03 : 0;
            longProcessingPerSecond = rng.nextDouble() * 0.02;
            slowCallback = rng.nextDouble() * 0.2;
        }

        /**
         * Turns off a kind of fault or workload.
         */
        private void disable(String name) {
            switch (name) {
                case "longProcessing":
                    longProcessingPerSecond = 0;
                    break;
                case "slowCallback":
                    slowCallback = 0;
                    break;
                case "appendFailure":
                    appendFailure = 0;
                    break;
                case "slowReplication":
                    slowReplication = 0;
                    break;
                case "failover":
                    failoverPerSecond = 0;
                    break;
                case "disconnect":
                    disconnectPerSecond = 0;
                    break;
                case "slowNetwork":
                    slowNetwork = 0;
                    verySlowNetwork = 0;
                    break;
                case "crash":
                    crashPerSecond = 0;
                    break;
                case "close":
                    closePerSecond = 0;
                    break;
                case "unsubscribe":
                    unsubscribePerSecond = 0;
                    break;
                case "changeSubscription":
                    changeSubscriptionPerSecond = 0;
                    break;
                case "static":
                    staticProbability = 0;
                    break;
                case "stall":
                    stallPerSecond = 0;
                    break;
                case "deposed":
                    deposedProbability = 0;
                    break;
                case "logDirFailure":
                    logDirFailureProbability = 0;
                    break;
                case "linger":
                    appendLingerMs = -1;
                    break;
                case "maxMessageBytes":
                    maxMessageBytes = HeartbeatSimCoordinator.DEFAULT_MAX_MESSAGE_BYTES;
                    maxMessageBytesFactor = 0;
                    break;
                case "loadBuffer":
                    loadBufferSize = GroupCoordinatorConfig.OFFSETS_LOAD_BUFFER_SIZE_DEFAULT;
                case "compaction":
                    compaction = false;
                    break;
                case "checkLoads":
                    checkLoads = false;
                    break;
                case "deleteGroup":
                    deleteGroupDisabled = true;
                    break;
                case "remoteAssignor":
                    remoteAssignors = false;
                    break;
                case "racks":
                    brokerRacks = Arrays.asList(null, null, null);
                    clientRackProbability = 0;
                    // The replicas start at broker 0, as without the client features: the
                    // brokers that the clients fetch from do not change the draws.
                    randomFirstReplica = false;
                    break;
                case "topicChanges":
                    topicChangePerSecond = 0;
                    restoreMetadataMaxAge();
                    break;
                case "pattern":
                    patternProbability = 0;
                    restoreMetadataMaxAge();
                    break;
                case "wakeup":
                    wakeupProbability = 0;
                    break;
                case "interrupt":
                    interruptProbability = 0;
                    break;
                case "shortApiTimeout":
                    shortApiTimeoutProbability = 0;
                    break;
                case "throwingCallback":
                    throwingCallbackProbability = 0;
                    break;
                case "manualAssign":
                    manualAssignProbability = 0;
                    break;
                case "noListener":
                    noListenerProbability = 0;
                    break;
                case "fetchBuffer":
                    fetchBufferProbability = 0;
                    break;
                case "networkThreadLatency":
                    networkThreadLatencyProbability = 0;
                    break;
                case "applications":
                    List.of("wakeup", "interrupt", "shortApiTimeout", "throwingCallback", "manualAssign", "noListener", "fetchBuffer",
                        "networkThreadLatency").forEach(this::disable);
                    break;
                default:
                    throw new IllegalArgumentException("Unknown fault or workload " + name);
            }
        }

        /**
         * Parameters for scripted scenarios: fixed timeouts and no random faults or workload.
         */
        static Params scripted(Map<String, Integer> topics, String commitMode) {
            Params p = scripted(topics);
            p.commitMode = commitMode;
            p.autoCommitIntervalMs = 1000;
            return p;
        }

        static Params scripted(Map<String, Integer> topics) {
            Params p = new Params();
            p.profile = "scripted";
            p.compaction = false;
            p.checkLoads = false;
            p.topics.putAll(topics);
            p.commitMode = "none";
            p.autoCommitIntervalMs = 5000;
            p.assignor = "range";
            p.sessionTimeoutMs = 6000;
            p.heartbeatIntervalMs = 500;
            p.assignmentIntervalMs = 0;
            p.maxPollIntervalMs = 10_000;
            p.requestTimeoutMs = 5000;
            p.retryBackoffMs = 100;
            return p;
        }

        boolean autoCommit() {
            return commitMode.equals("auto");
        }

        @Override
        public String toString() {
            String protocolsString = usesClassic() ? " protocols=" + protocols +
                " classicAssignors=" + (classicAssignorDraw == null ? classicAssignors : "drawn-" + classicAssignorDraw) +
                " migration=" + migrationPolicy + " initialDelay=" + initialRebalanceDelayMs +
                " oldClients=" + oldClientProbability +
                (classicGroupMaxSize < Integer.MAX_VALUE ? " classicMaxSize=" + classicGroupMaxSize : "") +
                (consumerGroupMaxSize < Integer.MAX_VALUE ? " consumerMaxSize=" + consumerGroupMaxSize : "") : "";
            String coverageString = (remoteAssignors ? " remoteAssignors" : "") +
                (brokerRacks.stream().anyMatch(Objects::nonNull) ? " racks=" + brokerRacks + " clientRacks=" + String.format("%.2f", clientRackProbability) : "") +
                " rf<=" + maxReplicationFactor +
                (topicChangePerSecond > 0 ? " topicChanges=" + String.format("%.3f", topicChangePerSecond) : "") +
                (patternProbability > 0 ? " patterns=" + String.format("%.2f", patternProbability) + " re2j=" + String.format("%.2f", re2jProbability) : "");
            return "profile=" + profile + protocolsString + coverageString + " topics=" + topics + " consumers=" + initialConsumers + ".." + maxConsumers +
                " static=" + staticProbability + " commits=" + commitMode + " assignor=" + assignor +
                " session=" + sessionTimeoutMs + " hb=" + heartbeatIntervalMs + " assignmentInterval=" + assignmentIntervalMs +
                " maxPoll=" + maxPollIntervalMs + " requestTimeout=" + requestTimeoutMs + " chaos=" + chaosMs +
                " linger=" + appendLingerMs + " maxMessageBytes=" +
                (maxMessageBytesFactor > 0 ? String.format("x%.2f", maxMessageBytesFactor) : String.valueOf(maxMessageBytes)) +
                " loadBuffer=" + loadBufferSize +
                (compaction ? " compaction={" + compactionParams + "}" : " compaction=off") +
                (deleteGroupPerSecond > 0 ? String.format(" deleteGroup=%.3f/s", deleteGroupPerSecond) : "") +
                applicationsString();
        }

        private String applicationsString() {
            StringBuilder out = new StringBuilder();
            Map<String, Double> behaviors = new LinkedHashMap<>();
            behaviors.put("wakeup", wakeupProbability);
            behaviors.put("interrupt", interruptProbability);
            behaviors.put("shortApiTimeout", shortApiTimeoutProbability);
            behaviors.put("throwingCallback", throwingCallbackProbability);
            behaviors.put("manualAssign", manualAssignProbability);
            behaviors.put("noListener", noListenerProbability);
            behaviors.put("fetchBuffer", fetchBufferProbability);
            behaviors.put("networkThreadLatency", networkThreadLatencyProbability);
            behaviors.forEach((name, probability) -> {
                if (probability > 0) out.append(" ").append(name).append("=").append(String.format("%.2f", probability));
            });
            return out.toString();
        }
    }

    /**
     * The outcome of a run: the violations, the end of the trace and counters of what happened.
     */
    public record Result(long seed, Params params, List<String> violations, List<String> trace, Map<String, Integer> stats) { }

    /** A run stops after this many violations. */
    private static final int MAX_VIOLATIONS = 20;

    private record Event(long timeMs, long seq, String description, Runnable action) { }

    private final long seed;
    private final Random rng;
    // The faults of the coordinator's runtime and partition, so that they do not shift the other draws.
    private final Random runtimeRng;
    private static final long RUNTIME_PARAMS_SALT = 0x9E3779B97F4A7C15L;
    private static final long RUNTIME_SALT = 0xC2B2AE3D27D4EB4FL;
    private final Params params;
    private final MockTime time;
    private final PriorityQueue<Event> events = new PriorityQueue<>(
        Comparator.comparingLong(Event::timeMs).thenComparingLong(Event::seq));
    private long seq;
    private final long startMs;
    private boolean chaos = true;
    private boolean verbose;
    private final boolean scripted;
    private final List<RequestRule> requestRules = new ArrayList<>();
    private String currentRequest = "";
    private boolean currentRequestAbandoned;
    private RequestToken currentToken;
    private int writeCount;
    private final Map<Integer, List<Runnable>> writeActions = new HashMap<>();
    private final List<Predicate<String>> appendFailures = new ArrayList<>();
    private final Map<Predicate<String>, Long> slowReplications = new LinkedHashMap<>();

    // The ids that the coordinator draws for the classic members, from the seed.
    private final Random idRng;
    // The draws of the assignors, racks, topic changes and patterns during the run.
    private final Random coverageRng;
    // The draws of what the applications of the consumers do during the run.
    private final Random applicationRng;
    private final HeartbeatSimCluster cluster;
    // The settings that each classic consumer draws when it starts (ClassicConfig).
    private final Random classicRng;
    private final Random adminRng;
    private boolean deletingGroup;
    private final CoordinatorHooks hooks = new CoordinatorHooks();
    private final HeartbeatSimCompaction compaction;
    private final HeartbeatSimCoordinator coordinator;
    private final List<Driver> drivers = new ArrayList<>();
    private int consumerCounter;
    private final Map<String, Integer> instanceIds = new TreeMap<>();

    private final List<String> violations = new ArrayList<>();
    private final Set<String> reportedViolations = new HashSet<>();
    private final Deque<String> trace = new ArrayDeque<>();
    private final Map<String, Integer> stats = new TreeMap<>();
    /** The lines of the trace that a run keeps: heartbeat.sim.traceSize, 3000 by default. */
    private static final int TRACE_SIZE = Integer.getInteger("heartbeat.sim.traceSize", 3000);

    /**
     * A simulation with random parameters, workload and faults drawn from the seed.
     *
     * @param profile    The profile, drawn from the seed if empty.
     * @param commitMode The commit mode (auto or manual), drawn from the seed if empty.
     * @param disabled   The kinds of faults and workload that are turned off.
     */
    public HeartbeatSimulation(long seed, Optional<String> profile, Optional<String> commitMode, Set<String> disabled) {
        this(seed, profile, commitMode, Optional.empty(), disabled);
    }

    /**
     * @param protocols The group protocols of the consumers (consumer, classic, mixed, upgrade or
     *                  downgrade), drawn from the seed if empty.
     */
    public HeartbeatSimulation(
        long seed,
        Optional<String> profile,
        Optional<String> commitMode,
        Optional<String> protocols,
        Set<String> disabled
    ) {
        this(seed, new Random(seed), profile, commitMode, protocols, disabled);
    }

    private HeartbeatSimulation(
        long seed,
        Random rng,
        Optional<String> profile,
        Optional<String> commitMode,
        Optional<String> protocols,
        Set<String> disabled
    ) {
        this(seed, rng, Params.random(rng, new Random(~seed), new Random(seed ^ RUNTIME_PARAMS_SALT), new Random(coverageSeed(seed)),
            new Random(applicationSeed(seed)), profile, commitMode, protocols, disabled), false);
    }

    /**
     * @return The seed of the generators of the assignors, racks, topic changes and patterns,
     *         derived from the seed of the run.
     */
    private static long coverageSeed(long seed) {
        return seed * 0x9E3779B97F4A7C15L + 0x632BE59BD9B4E019L;
    }

    /**
     * @return The seed of the generators of what the applications do (Params#drawApplications),
     *         derived from the seed of the run, so that the runs without these behaviors do not
     *         depend on them.
     */
    private static long applicationSeed(long seed) {
        return seed * 0xD1B54A32D192ED03L + 0x8CB92BA72F3D8DD7L;
    }

    /**
     * A simulation for a scripted scenario: the test starts the consumers and runs the
     * simulation up to the points it wants to check.
     */
    static HeartbeatSimulation scripted(Params params) {
        HeartbeatSimulation simulation = new HeartbeatSimulation(0, new Random(0), params, true);
        simulation.chaos = false;
        simulation.coordinator.elect(0, 0);
        return simulation;
    }

    private HeartbeatSimulation(long seed, Random rng, Params params, boolean scripted) {
        this.seed = seed;
        this.rng = rng;
        this.runtimeRng = new Random(seed ^ RUNTIME_SALT);
        this.params = params;
        this.scripted = scripted;
        this.time = new MockTime(0, 1_000_000L, 0L);
        this.startMs = time.milliseconds();
        this.idRng = new Random(seed * 31 + 17);
        this.coverageRng = new Random(coverageSeed(seed) + 1);
        this.applicationRng = new Random(applicationSeed(seed) + 1);
        this.classicRng = new Random(seed * 1_000_003 + 101);
        // The deletions of the group are drawn from their own generator, so that the runs without
        // them do not change.
        this.adminRng = new Random(seed * 0x2545F4914F6CDD1DL + 0xAD);
        if (!scripted && Boolean.getBoolean("heartbeat.sim.deleteGroup") && !params.profile.equals("quiet") &&
            !params.deleteGroupDisabled && adminRng.nextBoolean()) {
            params.deleteGroupPerSecond = 0.005 + adminRng.nextDouble() * 0.02;
        }

        this.cluster = new HeartbeatSimCluster(params.brokerRacks);
        if (!params.randomFirstReplica) cluster.firstReplicaOnBrokerZero();
        params.topics.forEach((name, partitions) -> {
            Uuid id = new Uuid(rng.nextLong(), rng.nextLong());
            cluster.createTopic(name, id, partitions, 1 + coverageRng.nextInt(params.maxReplicationFactor), coverageRng,
                params.initialMaxLeaderEpoch);
        });

        Map<String, Object> configs = new HashMap<>();
        configs.put(GroupCoordinatorConfig.CONSUMER_GROUP_SESSION_TIMEOUT_MS_CONFIG, params.sessionTimeoutMs);
        configs.put(GroupCoordinatorConfig.CONSUMER_GROUP_MIN_SESSION_TIMEOUT_MS_CONFIG, 1000);
        configs.put(GroupCoordinatorConfig.CONSUMER_GROUP_HEARTBEAT_INTERVAL_MS_CONFIG, params.heartbeatIntervalMs);
        configs.put(GroupCoordinatorConfig.CONSUMER_GROUP_MIN_HEARTBEAT_INTERVAL_MS_CONFIG, 100);
        configs.put(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, params.assignmentIntervalMs);
        configs.put(GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNORS_CONFIG, List.of(
            params.assignor.equals("uniform") ? "uniform" : "range",
            params.assignor.equals("uniform") ? "range" : "uniform"));
        configs.put(GroupCoordinatorConfig.OFFSET_COMMIT_TIMEOUT_MS_CONFIG, 5000);
        configs.put(GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, params.migrationPolicy);
        configs.put(GroupCoordinatorConfig.GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, params.initialRebalanceDelayMs);
        configs.put(GroupCoordinatorConfig.GROUP_MIN_SESSION_TIMEOUT_MS_CONFIG, CLASSIC_MIN_SESSION_TIMEOUT_MS);
        configs.put(GroupCoordinatorConfig.GROUP_MAX_SESSION_TIMEOUT_MS_CONFIG, params.classicMaxSessionTimeoutMs);
        configs.put(GroupCoordinatorConfig.GROUP_MAX_SIZE_CONFIG, params.classicGroupMaxSize);
        configs.put(GroupCoordinatorConfig.CONSUMER_GROUP_MAX_SIZE_CONFIG, params.consumerGroupMaxSize);
        configs.put(GroupCoordinatorConfig.GROUP_COORDINATOR_APPEND_LINGER_MS_CONFIG, params.appendLingerMs);
        configs.put(GroupCoordinatorConfig.OFFSETS_LOAD_BUFFER_SIZE_CONFIG, params.loadBufferSize);
        this.compaction = new HeartbeatSimCompaction(new CompactionEnv(), new Random(seed * 0x9E3779B97F4A7C15L + 0x5EEDL),
            params.compaction, params.checkLoads, cluster);
        params.compactionParams = compaction.params().toString();
        this.coordinator = new HeartbeatSimCoordinator(
            time,
            hooks,
            configs,
            params.maxMessageBytes,
            cluster,
            compaction.log()
        );
        if (params.maxMessageBytesFactor > 0) coordinator.relativeMaxMessageBytes(params.maxMessageBytesFactor);
        compaction.attach(coordinator);
    }

    public HeartbeatSimulation verbose(boolean verbose) {
        this.verbose = verbose;
        return this;
    }

    /**
     * Sets the level of the loggers. The clients and the coordinator log at debug level in the
     * tests of this module, which slows the simulation down by orders of magnitude.
     */
    static void setLogLevel(Level level) {
        Configurator.setRootLevel(level);
        Configurator.setLevel("org.apache.kafka", level);
    }

    /**
     * Restores the levels of the loggers from the configuration file.
     */
    static void resetLogLevel() {
        Configurator.reconfigure();
    }

    // ---------------------------------------------------------------------------------------------
    // Scheduler.
    // ---------------------------------------------------------------------------------------------

    private void schedule(long delayMs, String description, Runnable action) {
        events.add(new Event(time.milliseconds() + Math.max(0, delayMs), seq++, description, action));
    }

    private long now() {
        return time.milliseconds() - startMs;
    }

    private void trace(String line) {
        String entry = String.format("%7d %s", now(), line);
        if (verbose) System.out.println(entry);
        trace.addLast(entry);
        if (trace.size() > TRACE_SIZE) trace.removeFirst();
    }

    private void count(String stat) {
        stats.merge(stat, 1, Integer::sum);
    }

    /**
     * The checks of the loads against the state of the log: the consumers they name are not the
     * cause.
     */
    private static final Set<String> LOAD_CHECKS = Set.of(
        "compacted-load-differs",
        "compacted-load-replay-error",
        "partial-deletion-on-load",
        "stale-partition-epoch-on-load",
        "loaded-state-differs-from-leader",
        "static-replacement-reverted-after-timeout",
        "load-ended-before-log-end"
    );

    /**
     * The kinds of violations that known issues of the protocol cause. A run reports them, but
     * only the other kinds fail it. {@link HeartbeatScenariosTest} reproduces the issues.
     */
    static final Set<String> KNOWN_ISSUES = Set.of(
        "stale-assignment-applied",
        "released-while-held",
        // A join that the client gave up on reaches the coordinator after the client got more
        // partitions: its owned partitions do not list them, so the group releases them while the
        // client holds them. The join heartbeat of the consumer protocol, or the JoinGroup of a
        // classic member of a consumer group (CurrentAssignmentBuilder#ownsRevokedPartitions).
        "released-by-stale-join",
        "released-by-stale-heartbeat",
        "stale-request-processed",
        "failed-leave-ghost",
        "remain-in-group-left",
        "remain-in-group-exception",
        "member-error-thrown",
        "callback-released-unowned",
        "commit-not-owned",
        // Issues of the classic protocol in consumer groups, reproduced by HeartbeatClassicTest.
        "upgrade-before-first-generation",
        "upgrade-drops-owned-partitions",
        "removed-member-rejoins-with-partitions",
        "heartbeat-after-downgrade",
        "sync-during-load",
        // Issues of groups whose classic members list different protocols.
        "sync-protocol-after-upgrade",
        "sync-protocol-after-downgrade",
        "sync-protocol-after-static-downgrade",
        "owned-partitions-of-first-protocol",
        "upgrade-member-without-group-protocol",
        "join-rejected-after-load",
        // The eager StickyAssignor of the leader moves a partition back to its owner of an older
        // generation without checking that the owner still subscribes to its topic.
        "assignment-outside-subscription",
        // The replacement of a static member during a rebalance is lost when the coordinator
        // moves before the leader's SyncGroup is written, or when the coordinator that gave the
        // new member id reverts the replacement as it unloads: the new instance is fenced.
        "static-member-lost-on-failover",
        // A static member that rejoins a stable classic group with more topics takes the
        // assignment of the member it replaces without a rebalance (KAFKA-12759).
        "static-rejoin-ignores-subscription",
        // ConsumerGroup#fromClassicGroup takes the last assignment of the classic group as the
        // target assignment of the classic generation, and the conversion bumps no group epoch
        // when the members that join or replace others bring no new topics (a static member with
        // the same subscription, a member with an empty subscription or an unresolved regex). The
        // partitions that the classic assignment leaves out stay unassigned: the empty assignments
        // of a rebalance in progress, the partitions in transfer of a cooperative rebalance, and
        // the partitions that topics got since the assignment.
        "upgrade-keeps-incomplete-assignment",
        // A consumer group converted to a classic group without a rebalance, by a static member
        // that replaces the last consumer of the consumer protocol with the same subscription:
        // ClassicGroup#fromConsumerGroup stores each member's target assignment as its classic
        // assignment at the group epoch, also for a classic member that has not received it
        // (partitions not released yet, or not revoked yet). The member stays at that generation,
        // its heartbeats return NONE, and it never gets the assignment that the group stores.
        "downgrade-keeps-undelivered-assignment",
        // A full classic group rejects the JoinGroup of a static member that replaces its own
        // instance, which a consumer group accepts.
        "static-rejoin-rejected-full-group",
        // A static member that does not rejoin in time stays in the generation with its last
        // subscription, whose owned partitions miss those it got since: the leader gives them to
        // other members while it holds them (KAFKA-8626).
        "static-member-stale-subscription",
        // A classic JoinGroup to a consumer group whose write times out leaves the member, once
        // the write is committed, without session timeout.
        "classic-join-timeout-ghost",
        // Issues that writes batched, timed out or lost on a failover reach, reproduced by
        // HeartbeatRuntimeTest. stale-append is a detector only.
        "conversion-too-large",
        "missed-high-watermark",
        "classic-protocol-counts",
        "stale-append",
        // Issues of the client features: assignors, topic changes and patterns.
        "preferred-assignor-tie",
        "stale-subscription-type",
        "join-keeps-regex",
        "join-keeps-assignor",
        // AbstractStickyAssignor#allSubscriptionsEqual skips the empty subscriptions that come
        // first: the leader gives the topics of the others to the members that subscribe to none.
        "classic-assignment-not-subscribed",
        "regex-change-keeps-target",
        "stale-epoch-after-recreation",
        "upgrade-keeps-stale-target",
        "static-leader-skips-metadata-change",
        "metadata-stall-unknown-topic-id",
        // AbstractStickyAssignor takes as owned a partition past the partition count of its topic,
        // which a member that held it before the topic was re-created with fewer partitions
        // reports: the leader assigns it, gives a partition to two members, or fails with
        // IllegalStateException in the constrained assignment.
        "sticky-owned-partition-past-partition-count",
        // ConsumerGroup#fromClassicGroup maps the assignment of each classic member to topic ids
        // by name (Utils#toTopicPartitionMap) without checking the partitions: after a topic is
        // re-created with fewer partitions, the members and their target assignments have
        // partitions past its partition count, on which the uniform assignor fails.
        "upgrade-assigns-missing-partitions",
        // A classic group whose leader assigned a partition to two members, which the classic
        // protocol accepts (e.g. sticky-owned-partition-past-partition-count), cannot be upgraded:
        // ConsumerGroup#fromClassicGroup gives every member its classic assignment at the
        // generation, and addPartitionEpochs throws IllegalStateException on the second owner, so
        // the heartbeat that triggers the upgrade gets UNKNOWN_SERVER_ERROR.
        "upgrade-fails-on-overlapping-assignment",
        // KAFKA-13435, fixed by KIP-814 for JoinGroup v9 and above only: a static leader that
        // rejoins a stable classic group with an older version is told the previous leader id,
        // so it never rebalances for the topics that changed.
        "static-leader-unaware-before-v9",
        // A response that resets the generation while ConsumerCoordinator#onJoinPrepare waits for
        // its auto-commit sets needsJoinPrepare again (KAFKA-12983), but joinGroupIfNeeded sends
        // the JoinGroup anyway; the next poll runs onJoinPrepare again, which clears isLeader after
        // the JoinGroup response made the consumer the leader: the leader never rejoins for the
        // topics that change.
        "leader-forgets-leadership",
        // AbstractStickyAssignor#performReassignments looks up the assignment of the previous owner
        // of a partition (a member that claims it at an older generation), which is missing when
        // that member does not take part in the reassignment (its topics have no partitions or no
        // other subscriber), and fails with NullPointerException.
        "sticky-previous-owner-not-reassignable",
        // A load of the compacted log replays a tombstone of a deletion whose other tombstones the
        // cleaner removed (KAFKA-21102, fixed on trunk after the base of the simulation).
        "partial-deletion-on-load",
        // A load of the compacted log that missed the records that took partitions from a member
        // replays a later record of the member with its stale partitions: addPartitionEpochs
        // throws (residual of KAFKA-19862).
        "stale-partition-epoch-on-load",
        // A classic JoinGroup with a member id to an empty consumer group removes the group in
        // memory, then fails with UNKNOWN_MEMBER_ID and drops the tombstones of the group.
        "group-removed-without-tombstones",
        // A static member replaces its instance in a stable classic group; the write times out,
        // so the group reverts the replacement in memory, but the batch stays in the log and is
        // committed: the leader and its log disagree on the member id of the instance (the revert
        // of classic-protocol-counts), which the loads that check the log detect. The revert also
        // fences the consumer that got the new member id (static-join-reverted-after-response).
        "static-replacement-reverted-after-timeout",
        // GroupMetadataManager#convertToClassicGroup applies the downgrade to the state while it
        // generates its records (replayRecords=false). When the conversion does not fit in the
        // current batch, CoordinatorContext#append flushes that batch first, which creates the
        // snapshot of the new batch's base offset after the downgrade; when the batch of the
        // conversion then fails (e.g. conversion-too-large), failCurrentBatch reverts to that
        // snapshot and keeps the classic group in memory while the log has the consumer group.
        "failed-write-keeps-conversion",
        // A static member replaces its instance in a stable classic group and the replacement is
        // written; a rebalance completes the JoinGroup of the new member before the write, then
        // the write times out and GroupMetadataManager#updateStaticMemberThenRebalanceOrCompleteJoin
        // reverts to the previous member id: the consumer that got the new one is fenced.
        "static-join-reverted-after-response",
        // AbstractHeartbeatRequestManager#poll sends the leave heartbeat of an expired poll timer
        // while a heartbeat is in flight and resets the request state; the member rejoins, and
        // AbstractMembershipManager#onHeartbeatSuccess applies the response of the earlier
        // heartbeat to the joining member: the epoch and the assignment it had before it left.
        "heartbeat-response-applied-after-leave",
        // A static classic member that replaces the last member of the consumer protocol
        // downgrades the group without a rebalance when the target assignment is current
        // (GroupMetadataManager#classicGroupJoinToConsumerGroup). ClassicGroup#add makes the first
        // member the leader, but the JoinGroup response of the consumer group names no leader:
        // the leader does not know that it leads, so no member rebalances for the topics that change.
        "downgrade-leader-unaware",
        // The classic protocol names partitions: a classic member that has not joined again since
        // the topic of a partition that it holds was deleted still holds the partition once a
        // topic of the same name is created, and fetches it while it rebalances. The consumer
        // group knows the partitions by topic id (CurrentAssignmentBuilder releases a partition
        // whose topic id has no epoch), so it gives the partition of the new topic to another
        // member at once.
        "recreated-partition-held-by-name",
        // Issues that the behaviors of the applications and the checks of offsets and timers
        // reach, reproduced by HeartbeatScenariosTest and HeartbeatRuntimeTest.
        // CommitRequestManager sends a commit queued or retried after the member left the group
        // with the member id and no epoch (-1); the coordinator takes it as a commit from outside
        // the group, which an empty or a deleted group accepts.
        "commit-without-epoch-accepted",
        // CoordinatorTimerImpl schedules a timer whose write failed again under its key after
        // 500 ms, over the newer timer that the shard scheduled since: a member that rejoined
        // with the same member id is fenced by the retry of its previous session timeout.
        "timer-retry-overrides-newer-timer",
        // GroupCoordinatorService#handleTopicsDeletion does not retry the deletion of the offsets
        // of a deleted topic on a coordinator that is loading or moving: the offsets stay, and a
        // fetch by name returns them for the topic created again with the same name.
        "deleted-topic-offsets-kept",
        // AsyncKafkaConsumer#updateGroupMetadata ignores the empty epoch of a member that went
        // stale, was fenced or failed: close() calls onPartitionsRevoked instead of onPartitionsLost.
        "close-revokes-after-membership-lost",
        // AbstractMembershipManager#leaveGroup keeps a STALE member STALE: the next poll event
        // makes it join again with the manual assignment of assign().
        "stale-member-rejoins-after-unsubscribe",
        // A fencing or a fatal error while the member is PREPARE_LEAVING completes the leave of
        // unsubscribe() without clearing the subscription; the onPartitionsRevoked of the leave
        // runs on a later poll and clears the subscription that the consumer has then.
        "unsubscribe-completed-by-fencing",
        // AbstractMembershipManager#onConsumerPoll clears the subscription update before it checks
        // that the member is UNSUBSCRIBED: a subscribe() that returned early during a leave is lost.
        "subscription-update-lost-while-leaving",
        // The heartbeat manager ignores GROUP_ID_NOT_FOUND only for an UNSUBSCRIBED member: the
        // response to a leave that unsubscribe() did not wait for is fatal to the member that
        // joins again.
        "late-leave-group-id-not-found-fatal",
        // A wakeup() completes the reconciliation check of the inflight poll event exceptionally
        // and the next poll reuses the event: collectFetch skips the revocation barrier.
        "wakeup-skips-revocation-barrier",
        // GroupMetadataManager#consumerGroupLeave has no epoch check: a leave heartbeat that the
        // client gave up on removes the member that rejoined since with the same member id.
        "late-leave-removes-rejoined-member",
        // ConsumerGroup#validateOffsetCommit accepts any partition at the member epoch: a commit of
        // a partition of a deleted topic, by a member that consumed it, is stored under the topic
        // created again with the same name.
        "commit-of-deleted-topic-stored-under-new-id"
    );

    /**
     * Issues that the simulation found and that no ticket or report covers yet. A run that
     * reaches one fails, but the symptoms that it causes are explained like those of the known
     * issues, so that the run reports the other violations that it finds.
     */
    static final Set<String> NEW_FINDINGS = Set.of(
        // A subscribe() after an unsubscribe() that threw before its leave completed (after an
        // interrupt): the leave's onPartitionsRevoked runs on a later poll, and its completion
        // (AbstractMembershipManager#clearAssignmentAndLeaveGroup) clears the new subscription.
        "subscription-cleared-by-earlier-leave",
        // AbstractMembershipManager#leaveGroup does not clear the subscription update of a
        // subscribe() that no poll event saw: after unsubscribe() and assign(), the first poll
        // makes the member join the group without a subscription.
        "subscription-update-kept-after-unsubscribe",
        // A reconciliation applies its assignment to the subscription state before it invokes
        // onPartitionsAssigned; when the callback throws, AbstractMembershipManager#revokeAndAssign
        // fails the reconciliation without updating the current assignment or reverting the
        // subscription state: the member reports, and later acknowledges, an assignment without
        // the new partitions while the consumer keeps them assigned and fetches them.
        "failed-assign-callback-keeps-partitions"
    );

    /**
     * Issues in how the coordinator handles the protocols of a request, whatever the consumer
     * holds.
     */
    private static final Set<String> PROTOCOL_ISSUES = Set.of(
        "sync-protocol-after-upgrade",
        "sync-protocol-after-downgrade",
        "sync-protocol-after-static-downgrade",
        "sync-protocol-inconsistent",
        "owned-partitions-of-first-protocol",
        "join-rejected-after-load",
        "upgrade-before-first-generation",
        "upgrade-member-without-group-protocol",
        "coordinator-error"
    );

    /**
     * Issues of the coordinator's writes, whatever the consumer holds.
     */
    private static final Set<String> WRITE_ISSUES = Set.of(
        "failed-leave-ghost",
        "group-removed-without-tombstones",
        "failed-write-keeps-conversion"
    );

    private static final Set<String> SYNC_PROTOCOL_ISSUES = Set.of(
        "sync-protocol-after-upgrade",
        "sync-protocol-after-downgrade",
        "sync-protocol-after-static-downgrade"
    );

    /**
     * Violations that are the consequences of an issue: they are explained when every consumer
     * they involve had a known issue before.
     */
    private static final Set<String> SYMPTOMS = Set.of(
        "double-assignment",
        "double-callback-ownership",
        "held-not-assigned",
        "callback-assigned-twice",
        "convergence",
        "no-position"
    );

    private final Map<String, Set<String>> issuesByConsumer = new HashMap<>();
    // The known issues of the run that concern the group rather than a consumer.
    private final Set<String> runIssues = new HashSet<>();
    // The topics of static members' subscriptions that a classic group ignored.
    private final Set<String> ignoredTopics = new TreeSet<>();

    /** A member changed its regex: the previous one, and the assignment epoch after the change. */
    private record RegexChange(String previousRegex, int assignmentEpoch) { }

    private final Map<String, RegexChange> regexChanges = new HashMap<>();
    // The assignment epoch of the consumer group created from a classic group, and of the one
    // whose target assignment left subscribed partitions out (upgrade-keeps-incomplete-assignment).
    private int upgradeAssignmentEpoch = -1;
    private int upgradeIncompleteAssignmentEpoch = -1;
    // The members to which a classic leader assigned partitions of topics they do not subscribe to.
    private final Set<String> classicAssignedOutsideSubscription = new HashSet<>();
    /**
     * The issues that keep the group rebalancing while they last: the group epoch bumped by the
     * heartbeats of a member whose assignor ties, and a classic leader that assigns partitions to
     * a member that does not subscribe to them, which joins again. The last time each was seen.
     */
    private static final Set<String> REBALANCING_ISSUES = Set.of("preferred-assignor-tie", "classic-assignment-not-subscribed",
        "assignment-outside-subscription");
    private final Map<String, Long> lastRebalancingIssueMs = new HashMap<>();
    // The generation of the classic group at the last time each of these issues was seen.
    private final Map<String, Integer> lastRebalancingIssueGeneration = new HashMap<>();
    // The assignment epoch of the last target assignment computed with a stale subscription type.
    private int staleSubscriptionTypeAssignmentEpoch = -1;
    // The generation of the classic group that ignored the new subscription of a static member.
    private int staticRejoinIgnoredGeneration = -1;
    // The generation of the classic group whose static leader skipped the assignment while the
    // topics had changed.
    private int skippedAssignmentGeneration = -1;
    // The generation of the classic group converted from a consumer group that stored an
    // assignment that a member did not receive.
    private int undeliveredDowngradeGeneration = -1;
    // The static member that leads a classic group without knowing it, and the generation.
    private String unawareLeaderMemberId;
    private int unawareLeaderGeneration = -1;
    // The leader of a classic group converted from a consumer group by a JoinGroup whose response
    // named no leader, and the generation; the generation once a topic change reached it.
    private String downgradeLeaderMemberId;
    private int downgradeLeaderGeneration = -1;
    private int downgradeLeaderMissedChangeGeneration = -1;

    /**
     * Counts the violation as explained when the model, not the protocol, is its cause.
     *
     * @return Whether the violation is explained.
     */
    private boolean explainedByModel(String kind) {
        if (LOAD_CHECKS.contains(kind)) return false;
        // A failover load outside the contract of delete.retention.ms gives the coordinator a
        // state that compaction does not guarantee, e.g. a member resurrected by a removed tombstone.
        if (compaction.outsideContract()) {
            count("explained:load-outside-delete-retention:" + kind);
            return true;
        }
        return false;
    }

    private void violation(String kind, String detail) {
        if (explainedByModel(kind)) return;
        if (KNOWN_ISSUES.contains(kind) || NEW_FINDINGS.contains(kind)) {
            for (String name : consumerNames(detail)) issuesByConsumer.computeIfAbsent(name, __ -> new TreeSet<>()).add(kind);
            runIssues.add(kind);
        }
        // The model of franz-go stays cooperative when a classic group names range, where franz-go
        // runs eagerly: from then on, what it holds is not what franz-go would hold. A known issue
        // recorded above still explains its symptoms, e.g. the ghost member of a failed LeaveGroup
        // stays in the group. The assignment of a classic leader comes from the Java assignor that
        // the model runs, for the subscriptions of the generation, whatever the leader holds.
        if (!PROTOCOL_ISSUES.contains(kind) && !WRITE_ISSUES.contains(kind) && !kind.equals("classic-assignment-not-subscribed") &&
            consumerNames(detail).stream().anyMatch(this::divergedFromFranzGo)) {
            count("explained:diverged-from-franz-go:" + kind);
            return;
        }
        if (SYMPTOMS.contains(kind)) {
            Set<String> names = consumerNames(detail);
            // One consumer holding a partition that it does not own explains a double ownership.
            if (!names.isEmpty() && names.stream().anyMatch(issuesByConsumer::containsKey)) {
                count("explained:" + kind);
                return;
            }
            // A classic group whose protocol counts drifted rejects members that it should accept.
            if (kind.equals("convergence") && (protocolCountsDrifted || convergenceExplained(detail))) {
                count("explained:" + kind);
                return;
            }
            // The group still rebalances because of an issue that lasts: seen recently, or at the
            // generation of the classic group, or the previous one, whose rebalance can last
            // up to the rebalance timeout.
            if (kind.equals("convergence")) {
                int generation = coordinator.consumerGroup(GROUP_ID).isPresent() ? -1 :
                    coordinator.classicGroup(GROUP_ID).map(ClassicGroup::generationId).orElse(-1);
                Optional<String> rebalancing = lastRebalancingIssueMs.entrySet().stream()
                    .filter(e -> now() - e.getValue() < 10_000 || generation >= 0 && lastRebalancingIssueGeneration.containsKey(e.getKey()) &&
                        generation - lastRebalancingIssueGeneration.get(e.getKey()) <= 1)
                    .map(Map.Entry::getKey).findFirst();
                if (rebalancing.isPresent()) {
                    count("explained:" + kind + ":" + rebalancing.get());
                    return;
                }
            }
            // The classic group is still at the generation that ignored the new subscription of a
            // static member, or the change of the topics.
            if ((kind.equals("convergence") || kind.equals("no-position")) && coordinator.consumerGroup(GROUP_ID).isEmpty()) {
                int generation = coordinator.classicGroup(GROUP_ID).map(ClassicGroup::generationId).orElse(-1);
                if (generation >= 0 && generation == staticRejoinIgnoredGeneration) {
                    count("explained:" + kind + ":static-rejoin-ignores-subscription");
                    return;
                }
                if (generation >= 0 && generation == skippedAssignmentGeneration) {
                    count("explained:" + kind + ":static-leader-skips-metadata-change");
                    return;
                }
                if (generation >= 0 && generation == undeliveredDowngradeGeneration) {
                    count("explained:" + kind + ":downgrade-keeps-undelivered-assignment");
                    return;
                }
                if (generation >= 0 && generation == downgradeLeaderMissedChangeGeneration) {
                    count("explained:" + kind + ":downgrade-leader-unaware");
                    return;
                }
            }
            // The target assignment is still the one computed with a stale subscription type.
            if (kind.equals("convergence") && staleSubscriptionTypeAssignmentEpoch >= 0 && coordinator.consumerGroup(GROUP_ID)
                .map(g -> g.assignmentEpoch() == staleSubscriptionTypeAssignmentEpoch).orElse(false)) {
                count("explained:" + kind + ":stale-subscription-type");
                return;
            }
        }
        count("violation:" + kind);
        if (REBALANCING_ISSUES.contains(kind)) {
            lastRebalancingIssueMs.put(kind, now());
            if (coordinator.consumerGroup(GROUP_ID).isEmpty()) {
                coordinator.classicGroup(GROUP_ID).ifPresent(g -> lastRebalancingIssueGeneration.put(kind, g.generationId()));
            }
        }
        if (reportedViolations.add(kind + ":" + detail)) {
            String entry = String.format("[%d ms] %s: %s%s", now(), kind, detail, protocolsOf(detail));
            violations.add(entry);
            trace("VIOLATION " + entry);
        }
    }

    /**
     * @return True if a known issue of the run keeps the group from converging: a ghost member (of a
     *         failed leave or of a classic join whose write timed out), a
     *         member that rejects every assignment of the leader, or a partition that no target
     *         assignment has since the coordinator skipped a rebalance (the group ignored a
     *         subscription, or kept the incomplete assignment of the classic group it converted).
     */
    private boolean convergenceExplained(String detail) {
        if (issuesByConsumer.values().stream().anyMatch(i -> i.contains("failed-leave-ghost") || i.contains("classic-join-timeout-ghost") ||
            i.contains("assignment-outside-subscription"))) {
            return true;
        }
        if (coordinatorFailedByKnownLoadError && coordinator.status() != HeartbeatSimCoordinator.Status.ACTIVE) {
            // The last load failed on a known replay error, and no election loaded the log again.
            count("explained:convergence:coordinator-failed-load");
            return true;
        }
        Matcher unassigned = Pattern.compile("^(\\w+)-\\d+ is not assigned").matcher(detail);
        if (unassigned.find() && subscriptionRevertedByStaleRequest(unassigned.group(1))) {
            count("explained:convergence:stale-request-processed");
            return true;
        }
        return unassigned.find(0) &&
            (ignoredTopics.contains(unassigned.group(1)) || runIssues.contains("upgrade-keeps-incomplete-assignment")) ||
            stuckConversion;
    }

    // The members whose subscription a heartbeat that the client gave up on changed.
    private final Set<String> subscriptionsRevertedByStaleRequest = new HashSet<>();
    // The topic ids whose offsets a coordinator kept because the deletion of the topic failed on it.
    private final Set<Uuid> topicsWithKeptOffsets = new HashSet<>();

    /**
     * The last commit of a partition that the coordinator accepted: when, the topic id that it was
     * stored under, who committed it, and whether it was the offset of a partition of a deleted
     * topic of the same name.
     */
    private record CommitEntry(long timeMs, Uuid topicId, String committer, boolean ofDeletedTopic) { }

    // The last accepted commit of each partition, by topic-partition name.
    private final Map<String, CommitEntry> lastCommits = new HashMap<>();
    private static final CommitEntry NO_COMMIT = new CommitEntry(-1, Uuid.ZERO_UUID, "", false);
    // The last load of the coordinator failed on a replay error of a known issue, which the
    // compaction driver reported; an active coordinator clears it.
    private boolean coordinatorFailedByKnownLoadError;

    /**
     * @return True if a running consumer subscribes to the topic but its member does not, since a
     *         heartbeat that the client gave up on changed the subscription of the member.
     */
    private boolean subscriptionRevertedByStaleRequest(String topic) {
        Optional<ConsumerGroup> group = coordinator.consumerGroup(GROUP_ID);
        if (group.isEmpty()) return false;
        for (Driver d : drivers) {
            if (d.async == null || d.consumer.isClosed() || !subscriptionsRevertedByStaleRequest.contains(d.consumer.memberId()) ||
                !d.subscribedTopics().contains(topic)) {
                continue;
            }
            ConsumerGroupMember member = group.get().members().get(d.consumer.memberId());
            if (member == null || member.subscribedTopicNames().contains(topic)) continue;
            String regex = member.subscribedTopicRegex();
            boolean resolved = regex != null && !regex.isEmpty() &&
                group.get().resolvedRegularExpression(regex).map(r -> r.topics().contains(topic)).orElse(false);
            if (!resolved) return true;
        }
        return false;
    }

    // A conversion that a timer needs, to fence a member, does not fit in a batch.
    private boolean stuckConversion;

    public Result run() {
        try {
            return withSeededIds(() -> {
                coordinator.elect(rng.nextInt(NUM_BROKERS), 0);
                for (int i = 0; i < params.initialConsumers; i++) {
                    // The subscription, the delay and the protocol, in the order of the runs
                    // without the client features.
                    ClientSubscription subscription = drawSubscription("consumer");
                    long delayMs = rng.nextInt(2000);
                    String protocol = drawProtocol(params.initialClassicProbability);
                    startConsumer(null, subscription.forProtocol(protocol), delayMs, protocol, null);
                }
                schedule(1000, "chaos tick", this::chaosTick);
                schedule(params.chaosMs, "end of chaos", this::endChaos);
                compaction.start();
                long endMs = time.milliseconds() + params.chaosMs + params.settleMs;

                boolean extended = false;
                while (!events.isEmpty() && violations.size() < MAX_VIOLATIONS) {
                    if (events.peek().timeMs() > endMs) {
                        // A group that changed at the end of the settle time, e.g. when a member
                        // joins after a call that kept it from polling, gets the time of a few
                        // heartbeats to converge, once.
                        if (extended || lastGroupChangeMs <= endMs - LATE_GROUP_CHANGE_MS) break;
                        extended = true;
                        endMs = lastGroupChangeMs + LATE_GROUP_CHANGE_MS;
                        count("settle:extended");
                        trace("the group changed at " + (lastGroupChangeMs - startMs) + " ms: the run continues until " +
                            (endMs - startMs) + " ms");
                        continue;
                    }
                    Event event = events.poll();
                    if (event.timeMs() > time.milliseconds()) time.sleep(event.timeMs() - time.milliseconds());
                    try {
                        event.action().run();
                    } catch (Throwable t) {
                        exception(event.description(), t);
                    }
                    check();
                }
                if (violations.size() < MAX_VIOLATIONS) checkConvergence();
                if (coordinator.loadsCompared() > 0) stats.put("load:compared-with-previous-leader", coordinator.loadsCompared());
                return new Result(seed, params, violations, new ArrayList<>(trace), stats);
            });
        } finally {
            drivers.forEach(d -> d.consumer.shutdown());
        }
    }

    /**
     * Runs the body with the ids that the coordinator draws for the classic members drawn from
     * the seed: {@code UUID#randomUUID} answers from the generator of the simulation on this
     * thread, so that a seed reproduces its run.
     */
    private <T> T withSeededIds(Supplier<T> body) {
        if (!classicInUse()) return body.get();
        try (MockedStatic<UUID> uuids = Mockito.mockStatic(UUID.class, Mockito.CALLS_REAL_METHODS)) {
            uuids.when(UUID::randomUUID).thenAnswer(invocation -> new UUID(idRng.nextLong(), idRng.nextLong()));
            return body.get();
        }
    }

    private boolean classicInUse() {
        return params.usesClassic() || drivers.stream().anyMatch(d -> d.async == null);
    }

    /**
     * @return The protocol of a consumer that starts: classic with the probability.
     */
    private String drawProtocol(double classicProbability) {
        if (classicProbability <= 0) return "consumer";
        if (classicProbability >= 1) return "classic";
        return rng.nextDouble() < classicProbability ? "classic" : "consumer";
    }

    // ---------------------------------------------------------------------------------------------
    // Scripted scenarios.
    // ---------------------------------------------------------------------------------------------

    /**
     * A one-shot rule for the next request of a consumer that matches: it arrives after the
     * delay, or it is lost if the delay is negative.
     */
    private record RequestRule(String consumer, ApiKeys apiKey, Predicate<AbstractRequest> matches, long delayMs,
                               boolean loseResponse) { }

    Driver start(String name, String instanceId, Set<String> topics) {
        return startConsumer(name, instanceId, ClientSubscription.topics(topics), 0, "consumer", null, Map.of(), null);
    }

    /** Starts a consumer that uses the classic protocol. */
    Driver startClassic(String name, String instanceId, Set<String> topics) {
        return startConsumer(name, instanceId, ClientSubscription.topics(topics), 0, "classic", null, Map.of(), null);
    }

    /** Starts a consumer that uses the classic protocol with the given settings. */
    Driver startClassic(String name, String instanceId, Set<String> topics, ClassicConfig config) {
        return startConsumer(name, instanceId, ClientSubscription.topics(topics), 0, "classic", null, Map.of(), config);
    }

    /** Starts a consumer that uses the classic protocol with the given assignors, in order of preference. */
    Driver startClassic(String name, String instanceId, Set<String> topics, List<String> assignors) {
        return startClassic(name, instanceId, topics, assignors, null);
    }

    /** Starts a consumer that uses the classic protocol with the given assignors and settings. */
    Driver startClassic(String name, String instanceId, Set<String> topics, List<String> assignors, ClassicConfig config) {
        List<String> saved = params.classicAssignors;
        params.classicAssignors = assignors;
        try {
            return startConsumer(name, instanceId, ClientSubscription.topics(topics), 0, "classic", null, Map.of(), config);
        } finally {
            params.classicAssignors = saved;
        }
    }

    /** Starts a consumer with the subscription, the protocol (consumer or classic) and the extra configs. */
    Driver start(String name, String instanceId, ClientSubscription subscription, String protocol, Map<String, Object> configs) {
        return startConsumer(name, instanceId, subscription, 0, protocol, null, configs, null);
    }

    /**
     * Starts a consumer of the consumer protocol whose application behaves as the driver says:
     * the options of its consumer and the behaviors that the setup sets on the driver.
     */
    Driver start(String name, String instanceId, Set<String> topics, SimConsumer.Options options, Map<String, Object> configs,
                 Consumer<Driver> setup) {
        return startConsumer(name, instanceId, ClientSubscription.topics(topics), 0, "consumer", null, configs, null, options, setup);
    }

    /** Creates a topic now, as the controller publishes it. */
    void createTopic(String name, int partitions) {
        applyTopicChange(cluster.createTopic(name, new Uuid(coverageRng.nextLong(), coverageRng.nextLong()), partitions,
            params.maxReplicationFactor, coverageRng, 0));
    }

    /** Deletes a topic now, as the controller publishes it. */
    void deleteTopic(String name) {
        applyTopicChange(cluster.deleteTopic(name));
    }

    /** Moves the replicas and the leader of a partition now, as the controller publishes it. */
    void reassign(String name, int partition) {
        applyTopicChange(cluster.reassign(name, partition));
    }

    /** Adds partitions to a topic now, as the controller publishes it. */
    void addPartitions(String name, int partitions) {
        applyTopicChange(cluster.addPartitions(name, partitions));
    }

    HeartbeatSimCluster cluster() {
        return cluster;
    }

    /** Runs the simulation until the given time since the start. */
    void runUntil(long timeMs) {
        withSeededIds(() -> {
            long endMs = startMs + timeMs;
            while (!events.isEmpty() && events.peek().timeMs() <= endMs) {
                Event event = events.poll();
                if (event.timeMs() > time.milliseconds()) time.sleep(event.timeMs() - time.milliseconds());
                try {
                    event.action().run();
                } catch (Throwable t) {
                    exception(event.description(), t);
                }
                check();
            }
            if (time.milliseconds() < endMs) time.sleep(endMs - time.milliseconds());
            return null;
        });
    }

    /** Stops the threads of the consumers. */
    void shutdown() {
        drivers.forEach(d -> d.consumer.shutdown());
    }

    void at(long timeMs, String description, Runnable action) {
        schedule(startMs + timeMs - time.milliseconds(), description, action);
    }

    /** The next request of the consumer with the api key that matches arrives after the delay. */
    void delayRequest(Driver driver, ApiKeys apiKey, Predicate<AbstractRequest> matches, long delayMs) {
        delayRequest(driver.name, apiKey, matches, delayMs);
    }

    /** The next request of the consumer with the api key that matches arrives after the delay, or is lost if negative. */
    void delayRequest(String consumer, ApiKeys apiKey, Predicate<AbstractRequest> matches, long delayMs) {
        requestRules.add(new RequestRule(consumer, apiKey, matches, delayMs, false));
    }

    /** The next request of the consumer with the api key that matches is processed but its response is lost. */
    void loseResponse(String consumer, ApiKeys apiKey, Predicate<AbstractRequest> matches) {
        requestRules.add(new RequestRule(consumer, apiKey, matches, 0, true));
    }

    /** Runs the action after the coordinator wrote the given number of batches. */
    void afterWrite(int count, Runnable action) {
        writeActions.computeIfAbsent(count, __ -> new ArrayList<>()).add(action);
    }

    int writeCount() {
        return writeCount;
    }

    Optional<Driver> driver(String name) {
        return drivers.stream().filter(d -> d.name.equals(name)).findFirst();
    }

    /** The coordinator moves now; the new leader keeps the uncommitted batches or not. */
    void failover(int node, long electionDelayMs, boolean keepUncommitted) {
        failover(node, electionDelayMs, 0, keepUncommitted);
    }

    /** The coordinator moves now; the new leader loads the log for the duration. */
    void failover(int node, long electionDelayMs, long loadDurationMs, boolean keepUncommitted) {
        failover(node, electionDelayMs, loadDurationMs, 0, keepUncommitted);
    }

    /**
     * The coordinator moves now; the previous leader keeps serving for {@code deposedMs}, and
     * the new leader keeps the uncommitted batches or not and loads the log for the duration.
     */
    void failover(int node, long electionDelayMs, long loadDurationMs, long deposedMs, boolean keepUncommitted) {
        // A failover is already in progress.
        if (coordinator.status() == HeartbeatSimCoordinator.Status.NONE) return;
        trace("coordinator fails over, " + (keepUncommitted ? "keeping" : "dropping") + " the uncommitted batches; node " +
            node + " elected in " + electionDelayMs + " ms");
        coordinator.failover(node, electionDelayMs, loadDurationMs, deposedMs,
            candidates -> keepUncommitted ? candidates.get(candidates.size() - 1) : candidates.get(0));
    }

    /** A follower lags for the duration: the high watermark of the coordinator's log stalls. */
    void lagReplication(long durationMs) {
        coordinator.lagReplication(durationMs);
    }

    /** The coordinator thread of the leader is busy for the duration. */
    void stallCoordinator(long durationMs) {
        coordinator.stall(durationMs);
    }

    /** The log directory of the leader fails; the failover is up to the test. */
    void failLogDir() {
        coordinator.failLogDir();
    }

    HeartbeatSimCoordinator coordinator() {
        return coordinator;
    }

    /** The requests that the consumer sends to the brokers between the two times are lost. */
    void partition(Driver driver, long fromMs, long toMs) {
        driver.partitionedFromMs = startMs + fromMs;
        driver.partitionedToMs = startMs + toMs;
    }

    /** The append of the next write whose request description matches fails. */
    void failAppend(Predicate<String> request) {
        appendFailures.add(request);
    }

    /** The next write whose request description matches takes the delay to be committed. */
    void slowReplication(Predicate<String> request, long delayMs) {
        slowReplications.put(request, delayMs);
    }

    void checkConvergenceNow() {
        checkConvergence();
    }

    List<String> violations() {
        return violations;
    }

    List<String> trace() {
        return new ArrayList<>(trace);
    }

    Optional<ConsumerGroup> group() {
        return coordinator.consumerGroup(GROUP_ID);
    }

    Optional<ClassicGroup> classicGroup() {
        return coordinator.classicGroup(GROUP_ID);
    }

    private void exception(String description, Throwable t) {
        Optional<Driver> leader = description.endsWith(" application thread") ?
            driver(description.substring(0, description.indexOf(' '))) : Optional.empty();
        SortedMap<String, SortedSet<String>> pastPartitionCount = leader.map(this::ownedPastPartitionCount).orElse(new TreeMap<>());
        if (t instanceof IllegalStateException && String.valueOf(t.getMessage()).equals("Invalid state transition from LEAVING to PREPARE_LEAVING")) {
            violation("remain-in-group-exception", description + ": " + t.getMessage());
        } else if (t instanceof NullPointerException && leader.isPresent() &&
            stackTrace(t).contains("AbstractStickyAssignor$GeneralAssignmentBuilder.performReassignments") &&
            !notReassignablePreviousOwners(leader.get()).isEmpty()) {
            violation("sticky-previous-owner-not-reassignable", "the sticky assignor of the leader " + leader.get().name +
                " fails at generation " + leader.get().leaderGeneration + " with " + t + ": members whose topics have no " +
                "partitions or no other subscriber also claim " + notReassignablePreviousOwners(leader.get()) + "; subscriptions " +
                leader.get().leaderSubscriptions.entrySet().stream().map(e -> memberName(e.getKey()) + e.getValue()).toList());
            // The exception ends the application thread: the application stops.
            leader.get().stopAfter("poll: " + t);
        } else if (t instanceof IllegalStateException && stackTrace(t).contains("AbstractStickyAssignor") && !pastPartitionCount.isEmpty()) {
            violation("sticky-owned-partition-past-partition-count", "the sticky assignor of the leader " + leader.get().name +
                " fails at generation " + leader.get().leaderGeneration + " with " + t + " from owned partitions past the " +
                "partition count of their topic: " + pastPartitionCount);
            // The exception ends the application thread: the application stops.
            leader.get().stopAfter("poll: " + t);
        } else {
            violation("exception", description + ": " + stackTrace(t));
        }
    }

    /**
     * @return The classic consumers that the detail names, if any.
     */
    private String protocolsOf(String detail) {
        if (!classicInUse()) return "";
        List<String> classic = consumerNames(detail).stream()
            .filter(name -> driver(name).map(d -> d.async == null).orElse(false))
            .toList();
        return classic.isEmpty() ? " {no classic consumer}" : " {classic: " + String.join(", ", classic) + "}";
    }

    private boolean divergedFromFranzGo(String name) {
        return drivers.stream().anyMatch(d -> d.name.equals(name) && d.divergedFromFranzGo);
    }

    private Set<String> consumerNames(String detail) {
        Set<String> names = new TreeSet<>();
        Matcher matcher = Pattern.compile("\\b(C\\d+)\\b").matcher(detail);
        while (matcher.find()) names.add(matcher.group(1));
        // Member ids of the convergence check.
        for (Driver d : drivers) {
            String memberId = d.consumer.memberId();
            if (!memberId.isEmpty() && detail.contains(memberId)) names.add(d.name);
        }
        return names;
    }

    private static String stackTrace(Throwable t) {
        StringWriter writer = new StringWriter();
        t.printStackTrace(new PrintWriter(writer));
        String[] lines = writer.toString().split("\n");
        return String.join("\n", Arrays.copyOf(lines, Math.min(lines.length, 12)));
    }

    // ---------------------------------------------------------------------------------------------
    // Coordinator hooks and faults.
    // ---------------------------------------------------------------------------------------------

    private final class CoordinatorHooks implements HeartbeatSimCoordinator.Hooks {
        @Override
        public void schedule(long delayMs, String description, Runnable action) {
            HeartbeatSimulation.this.schedule(delayMs, description, action);
        }

        @Override
        public long replicationDelayMs(List<String> operations) {
            if (scripted) {
                for (Iterator<Map.Entry<Predicate<String>, Long>> it = slowReplications.entrySet().iterator(); it.hasNext(); ) {
                    Map.Entry<Predicate<String>, Long> rule = it.next();
                    if (operations.stream().anyMatch(rule.getKey())) {
                        it.remove();
                        trace("coordinator replicates the write of " + String.join(", ", operations) + " in " + rule.getValue() + " ms");
                        return rule.getValue();
                    }
                }
                return 1;
            }
            return 1 + runtimeRng.nextInt(10);
        }

        @Override
        public Object currentRequest() {
            return currentToken;
        }

        @Override
        public void restoreRequest(Object request) {
            HeartbeatSimulation.this.restoreRequest((RequestToken) request);
        }

        @Override
        public String requestLabel() {
            return currentRequest;
        }

        @Override
        public long executorDelayMs() {
            if (scripted) return 1;
            if (chaos && coverageRng.nextInt(10) == 0) return 100 + coverageRng.nextInt(3000);
            return 1 + coverageRng.nextInt(20);
        }

        @Override
        public void onTopicsDeletedFailed(List<GroupCoordinatorShard.DeletedTopic> deletedTopics, Throwable error) {
            // GroupCoordinatorService logs the error: the offsets of the topics stay.
            count("topics-deleted-offsets-kept:" + error.getClass().getSimpleName());
            deletedTopics.forEach(topic -> topicsWithKeptOffsets.add(topic.id()));
            trace("the offsets of the deleted topics " + deletedTopics + " are not deleted: " + error.getClass().getSimpleName());
        }

        @Override
        public boolean failAppend(List<String> operations) {
            if (scripted) {
                for (Iterator<Predicate<String>> it = appendFailures.iterator(); it.hasNext(); ) {
                    Predicate<String> rule = it.next();
                    if (operations.stream().anyMatch(rule)) {
                        it.remove();
                        trace("coordinator append fails for " + String.join(", ", operations));
                        return true;
                    }
                }
                return false;
            }
            boolean fail = chaos && runtimeRng.nextDouble() < params.appendFailure;
            if (fail) {
                count("fault:append-failure");
                trace("coordinator append fails for " + String.join(", ", operations));
            }
            return fail;
        }

        @Override
        public void onBatchFailed(List<String> operations, boolean conversion, Throwable error) {
            String name = error.getClass().getSimpleName();
            count("batch-failure:" + name);
            trace("coordinator batch of " + operations + " fails with " + name);
            if (error instanceof NotCoordinatorException || error instanceof NotLeaderOrFollowerException ||
                error instanceof KafkaStorageException) {
                // The coordinator unloads: the next leader loads the members from the log.
                return;
            }
            // The state is reverted while the coordinator stays active.
            operations.forEach(HeartbeatSimulation.this::markLeaveAppendFailure);
            if (error instanceof RecordTooLargeException) {
                String detail = "a batch of " + operations + " exceeds max.message.bytes " + coordinator.maxMessageBytes() + ": " +
                    error.getMessage();
                if (operations.size() > 1) {
                    // The runtime starts a new batch for an atomic write that does not fit.
                    violation("shared-batch-too-large", detail);
                } else if (conversion) {
                    // A timer retries the operation that needs the conversion forever.
                    if (operations.stream().allMatch(op -> op.startsWith("Timeout("))) stuckConversion = true;
                    violation("conversion-too-large", detail);
                } else {
                    violation("write-too-large", detail);
                }
            }
        }

        @Override
        public void onLoadMismatchExplained(Map<String, String> outOfSync, String detail) {
            if (outOfSync.containsValue("static-replacement-reverted-after-timeout")) {
                // As the loads that check the log report it.
                violation("static-replacement-reverted-after-timeout", "the new leader loaded the JoinGroup whose write timed " +
                    "out, which the previous leader reverted: " + detail);
            }
            if (outOfSync.containsValue("failed-write-keeps-conversion")) count("explained:load-mismatch:failed-write-keeps-conversion");
        }

        @Override
        public void onLoadMismatch(String detail) {
            if (compaction.groupRemovedWithoutRecords()) {
                // The log still has a group that the previous leader removed without tombstones.
                count("explained:load-mismatch:group-removed-without-tombstones");
                return;
            }
            violation("load-mismatch", detail);
        }

        @Override
        public void onMissedHighWatermark(String detail) {
            violation("missed-high-watermark", detail);
        }

        @Override
        public void onStaleAppend(String detail) {
            violation("stale-append", detail);
        }

        @Override
        public void onWriteTimeout(String operation, boolean inLog) {
            count("write-timeout");
            trace("coordinator write of " + operation + " times out");
            checkStaticJoinRevertedAfterResponse(operation);
            if (inLog && operation.endsWith("JOIN_GROUP")) compaction.onClassicJoinTimedOut(GROUP_ID);
            if (!inLog || currentToken == null || currentToken.inFlight().request.apiKey() != ApiKeys.JOIN_GROUP) return;
            ClientRequest request = currentToken.inFlight().request;
            Set<String> memberIds = new TreeSet<>(currentToken.inFlight().joinedMembers);
            memberIds.add(((JoinGroupRequest) request.requestBuilder().build(version(request))).data().memberId());
            // A classic member that joins a consumer group gets its session timeout once its
            // records are written.
            for (String memberId : memberIds) {
                Optional<ConsumerGroupMember> member = coordinator.consumerGroup(GROUP_ID).map(g -> g.members().get(memberId));
                if (member.isPresent() && !coordinator.hasMemberTimeout(GROUP_ID, memberId)) {
                    violation("classic-join-timeout-ghost", operation + " with member " + shortId(memberId) + " timed out: the member " +
                        "is in the consumer group at epoch " + member.get().memberEpoch() + " with " +
                        describe(member.get().assignedPartitions()) + " but has no session, join or sync timeout");
                }
            }
        }

        @Override
        public void trace(String line) {
            HeartbeatSimulation.this.trace("coordinator: " + line);
        }

        @Override
        public void onInternalError(String description, Throwable error) {
            // The compaction driver reported the replay error that failed the load by its kind.
            if (compaction.reportedLoadError(error)) {
                coordinatorFailedByKnownLoadError = true;
                return;
            }
            if (error instanceof NoSuchElementException && stackTrace(error).contains("ConsumerGroup.fromClassicGroup")) {
                // The classic group has no protocol before its first generation. The conversion
                // answers the JoinGroup requests of the members of the classic group before it
                // fails: a member that does not join again is still new, so the group keeps it
                // until the join timeout of new members rather than its session timeout, and
                // cannot complete the join phase without it.
                violation("upgrade-before-first-generation", description + "; members of the classic group " +
                    coordinator.classicGroup(GROUP_ID).map(g -> g.allMembers().stream().map(ClassicGroupMember::clientId).sorted().toList())
                        .orElse(List.of()));
                return;
            }
            if (error instanceof IllegalArgumentException && String.valueOf(error.getMessage()).startsWith("Member does not support protocol") &&
                stackTrace(error).contains("ConsumerGroup.fromClassicGroup")) {
                // A member that joined after the classic group selected its protocol may not list it.
                violation("upgrade-member-without-group-protocol", description + ": " + error.getMessage());
                return;
            }
            if (error instanceof IllegalStateException && String.valueOf(error.getMessage()).startsWith("Cannot set the epoch of") &&
                stackTrace(error).contains("ConsumerGroup.fromClassicGroup")) {
                SortedMap<String, SortedSet<String>> shared = classicPartitionsAssignedTwice();
                if (!shared.isEmpty()) {
                    violation("upgrade-fails-on-overlapping-assignment", description + ": the classic group assigns " + shared +
                        " to more than one member, and the conversion fails on the second owner: " + error.getMessage());
                    // The consumer of the request gets UNKNOWN_SERVER_ERROR.
                    if (currentToken != null) {
                        String name = currentToken.label().split(" ")[0];
                        issuesByConsumer.computeIfAbsent(name, __ -> new TreeSet<>()).add("upgrade-fails-on-overlapping-assignment");
                    }
                    return;
                }
            }
            if (failedInAssignor(error) && failedOnPartitionsPastPartitionCount(description, error)) {
                // The consumer of the request gets UNKNOWN_SERVER_ERROR.
                if (currentToken != null) {
                    String name = currentToken.label().split(" ")[0];
                    issuesByConsumer.computeIfAbsent(name, __ -> new TreeSet<>()).add("upgrade-assigns-missing-partitions");
                }
                return;
            }
            violation("coordinator-error", description + ": " + stackTrace(error));
        }

        /**
         * @return True if the assignor failed on partitions past the partition count of their
         *         topic, which the conversion of the classic group gives the members: those that
         *         the consumer group already has, or those of the classic group that a heartbeat of
         *         the consumer protocol converts, whose write the failure discards.
         */
        private boolean failedOnPartitionsPastPartitionCount(String description, Throwable error) {
            Optional<ConsumerGroup> consumerGroup = coordinator.consumerGroup(GROUP_ID);
            if (consumerGroup.isPresent()) {
                if (!runIssues.contains("upgrade-assigns-missing-partitions") ||
                    partitionsPastPartitionCount(consumerGroup.get()).isEmpty()) {
                    return false;
                }
                count("explained:coordinator-error:upgrade-assigns-missing-partitions");
                return true;
            }
            Optional<ClassicGroup> classicGroup = coordinator.classicGroup(GROUP_ID);
            if (!description.startsWith("consumer-group-heartbeat") || classicGroup.isEmpty()) return false;
            SortedMap<String, SortedSet<String>> past = classicAssignmentsPastPartitionCount(classicGroup.get());
            if (past.isEmpty()) return false;
            violation("upgrade-assigns-missing-partitions", "the conversion of the classic group at generation " +
                classicGroup.get().generationId() + " fails in the assignor with " + error + ": ConsumerGroup#fromClassicGroup gives " +
                "the members the partitions of their classic assignment past the partition count of their topic: " + past);
            return true;
        }

        /** @return True if the error comes from the computation of a target assignment by an assignor. */
        private boolean failedInAssignor(Throwable error) {
            return error.getCause() instanceof PartitionAssignorException ||
                Arrays.stream(error.getStackTrace()).anyMatch(frame -> frame.getClassName().startsWith("org.apache.kafka.coordinator.group.assignor."));
        }

        @Override
        public void onLoadStarted(HeartbeatSimCoordinator.Loader loader) {
            compaction.onLoadStarted(loader);
        }

        @Override
        public void onLoadFetch(HeartbeatSimCoordinator.Loader loader) {
            compaction.onLoadFetch(loader);
        }

        @Override
        public void onLoadCompleted(HeartbeatSimCoordinator.Loader loader, boolean failed) {
            compaction.onLoadCompleted(loader, failed);
        }

        @Override
        public void onLoadReplayError(HeartbeatSimCoordinator.Loader loader, long offset, Throwable error) {
            compaction.onLoadReplayError(loader, offset, error);
        }

        @Override
        public void onAppendFailed(List<CoordinatorRecord> records) {
            compaction.onAppendFailed(records);
        }

        @Override
        public void onFailedWriteKeptConversion(String operation, Map<String, String> typesBefore, Map<String, String> typesAfter,
                                                Throwable error) {
            Set<String> converted = new TreeSet<>();
            typesBefore.forEach((groupId, type) -> {
                if (typesAfter.containsKey(groupId) && !typesAfter.get(groupId).equals(type)) converted.add(groupId);
            });
            converted.forEach(compaction::onFailedWriteKeptConversion);
            violation("failed-write-keeps-conversion", operation + " converts " + converted.stream()
                .map(groupId -> groupId + " from " + typesBefore.get(groupId) + " to " + typesAfter.get(groupId)).toList() +
                " and its append flushed the previous batch, so the snapshot of its batch has the conversion; the batch fails with " +
                error.getClass().getSimpleName() + " and the leader keeps the conversion in memory while the log does not have it");
        }

        @Override
        public void onGroupRemovedWithoutRecords(String groupId, String operation) {
            compaction.onGroupRemovedWithoutRecords(groupId);
            violation("group-removed-without-tombstones", operation + " removed the empty consumer group " + groupId +
                " from the state without writing its tombstones: a load brings the group back");
        }

        @Override
        public void onWriteApplied(String description) {
            writeCount++;
            List<Runnable> actions = writeActions.remove(writeCount);
            if (actions != null) actions.forEach(action -> schedule(0, "after write " + writeCount, action));
        }

        @Override
        public void onPreferredAssignorFlip(ConsumerGroupHeartbeatRequestData request, String groupAssignor, String computedAssignor,
                                            int groupEpochBefore, int groupEpochAfter) {
            String name = drivers.stream().filter(d -> d.consumer.memberId().equals(request.memberId())).map(d -> d.name)
                .findFirst().orElse(request.memberId());
            Map<String, Long> preferences = new TreeMap<>();
            coordinator.consumerGroup(GROUP_ID).ifPresent(g -> g.members().values().forEach(m ->
                preferences.merge(m.serverAssignorName().orElse("none"), 1L, Long::sum)));
            violation("preferred-assignor-tie", name + " heartbeat at epoch " + request.memberEpoch() + " bumps the group epoch from " +
                groupEpochBefore + " to " + groupEpochAfter + " without changing its assignor: the group prefers " + groupAssignor +
                " but ConsumerGroup#computePreferredServerAssignor returns " + computedAssignor + " for the unchanged member; " +
                "members by assignor " + preferences);
        }

        @Override
        public void onStaleSubscriptionType(String memberId, String request, SubscriptionType used, SubscriptionType after,
                                            int assignmentEpoch) {
            String name = drivers.stream().filter(d -> d.consumer.memberId().equals(memberId)).map(d -> d.name)
                .findFirst().orElse(memberId);
            ConsumerGroup group = coordinator.consumerGroup(GROUP_ID).orElseThrow();
            StringBuilder subscriptions = new StringBuilder();
            group.members().values().forEach(m -> {
                String owner = drivers.stream().filter(d -> d.consumer.memberId().equals(m.memberId())).map(d -> d.name)
                    .findFirst().orElse(m.memberId());
                subscriptions.append(" ").append(owner).append(m.subscribedTopicNames())
                    .append(m.subscribedTopicRegex() == null || m.subscribedTopicRegex().isEmpty() ? "" : "'" + m.subscribedTopicRegex() + "'")
                    .append("->").append(describeTarget(group, m.memberId()));
            });
            if (used == SubscriptionType.HOMOGENEOUS) {
                staleSubscriptionTypeAssignmentEpoch = assignmentEpoch;
                violation("stale-subscription-type", name + " " + request +
                    " computes the target assignment at epoch " + assignmentEpoch + " as " + used + " but the group is " + after +
                    ": the subscription type was not updated with the member;" + subscriptions);
            } else {
                count("explained:stale-subscription-type-heterogeneous");
            }
        }

        @Override
        public void onHeartbeatApplied(ConsumerGroupHeartbeatRequestData request, ConsumerGroupMember before, ConsumerGroupMember after) {
            if (after != null && request.memberEpoch() == 0) checkJoinedMember(request, after);
            if (before != null && after != null && !Objects.equals(before.subscribedTopicRegex(), after.subscribedTopicRegex()) &&
                before.subscribedTopicRegex() != null && !before.subscribedTopicRegex().isEmpty()) {
                int assignmentEpoch = coordinator.consumerGroup(GROUP_ID).map(ConsumerGroup::assignmentEpoch).orElse(-1);
                regexChanges.put(after.memberId(), new RegexChange(before.subscribedTopicRegex(), assignmentEpoch));
            }
            Driver driver = drivers.stream().filter(d -> d.async != null && d.consumer.memberId().equals(request.memberId()))
                .findFirst().orElse(null);
            if (driver == null || driver.consumer.isClosed()) return;
            boolean staticLeave = request.memberEpoch() == -2 && before != null && after != null && before.memberEpoch() != -2 &&
                after.memberEpoch() == -2;
            if (currentRequestAbandoned && before != null && (after == null || staticLeave) && !driver.stopping && driver.subscribed() &&
                ACTIVE_MEMBER_STATES.contains(driver.async.state())) {
                // A leave heartbeat that the client gave up on removed the member that the client
                // joined again since, or set the static member to epoch -2.
                violation("late-leave-removes-rejoined-member", driver.name + " leave heartbeat at epoch " + request.memberEpoch() +
                    " processed after the client gave up on it; the client is " + driver.async.state() + " at epoch " +
                    driver.consumer.memberEpoch() + "; the member at epoch " + before.memberEpoch() + " with " +
                    describe(before.assignedPartitions()) + (after == null ? " leaves the group" : " goes to epoch -2"));
                return;
            }
            if (before == null || after == null) return;
            boolean assignmentChanged = !before.assignedPartitions().equals(after.assignedPartitions()) ||
                !before.partitionsPendingRevocation().equals(after.partitionsPendingRevocation());
            boolean subscriptionChanged = !before.subscribedTopicNames().equals(after.subscribedTopicNames()) ||
                !Objects.equals(before.subscribedTopicRegex(), after.subscribedTopicRegex());
            if (currentRequestAbandoned && (assignmentChanged || subscriptionChanged)) {
                // A heartbeat that the client gave up on (its connection timed out) changed the
                // assignment or the subscription of the member: the client does not get the
                // response, and sends its subscription again only when it changes.
                if (subscriptionChanged) subscriptionsRevertedByStaleRequest.add(after.memberId());
                violation("stale-request-processed", driver.name + " heartbeat at epoch " + request.memberEpoch() +
                    " processed after the client gave up on it; the client is " + driver.async.state() + " at epoch " +
                    driver.consumer.memberEpoch() + "; the member goes from " + describe(before.assignedPartitions()) + " to " +
                    describe(after.assignedPartitions()) + " at epoch " + after.memberEpoch() + (!subscriptionChanged ? "" :
                    " and its subscription from " + before.subscribedTopicNames() + " '" + before.subscribedTopicRegex() + "' to " +
                    after.subscribedTopicNames() + " '" + after.subscribedTopicRegex() + "'"));
            }
            // Leaving members release their partitions.
            if (request.memberEpoch() < 0 || driver.consumer.memberEpoch() < 0) return;
            checkReleasedPartitions(driver, request, before, after);
        }

        /**
         * Checks that a member that joins has the subscription and the server assignor of its
         * request: a join carries all the fields of the client, and a field it does not carry is
         * not set in the client. A static member that rejoins, or that replaces another one,
         * starts from the member that the group knows.
         */
        private void checkJoinedMember(ConsumerGroupHeartbeatRequestData request, ConsumerGroupMember after) {
            String name = drivers.stream().filter(d -> d.async != null && d.consumer.memberId().equals(request.memberId()))
                .map(d -> d.name).findFirst().orElse(request.memberId());
            String origin = request.instanceId() == null ? "" : " (static member " + request.instanceId() + ")";
            if (request.subscribedTopicRegex() == null && after.subscribedTopicRegex() != null && !after.subscribedTopicRegex().isEmpty()) {
                violation("join-keeps-regex", name + origin + " joins subscribed to " + request.subscribedTopicNames() +
                    " without a regex, but the member keeps the regex '" + after.subscribedTopicRegex() + "'");
            }
            if (request.serverAssignor() == null && after.serverAssignorName().isPresent()) {
                violation("join-keeps-assignor", name + origin + " joins without a server assignor, but the member keeps the " +
                    after.serverAssignorName().get() + " assignor");
            }
            if (request.rackId() == null && after.rackId() != null) {
                // The assignors of this version do not use the racks of the members.
                count("join-keeps-rack");
            }
        }

        /**
         * Checks that the heartbeat did not release partitions from the member while its client
         * holds them or is assigning them.
         */
        private void checkReleasedPartitions(
            Driver driver,
            ConsumerGroupHeartbeatRequestData request,
            ConsumerGroupMember before,
            ConsumerGroupMember after
        ) {
            Set<TopicPartition> held = new TreeSet<>(Comparator.comparing(TopicPartition::toString));
            held.addAll(driver.consumer.assignedPartitions());
            held.addAll(driver.consumer.ownedByCallbacks());
            after.assignedPartitions().forEach((topicId, partitions) ->
                partitions.keySet().forEach(p -> driver.releasedWhileTargeted.remove(new TopicPartition(topicName(topicId), p))));
            Set<TopicPartition> targeted = new TreeSet<>(Comparator.comparing(TopicPartition::toString));
            driver.target.forEach((topicId, partitions) ->
                partitions.forEach(p -> targeted.add(new TopicPartition(topicName(topicId), p))));
            if (driver.async.reconciliationInProgress()) {
                // The partitions that the reconciliation in progress is assigning.
                held.addAll(targeted);
            } else {
                // The client may start to reconcile its target before it receives the response.
                for (TopicPartition tp : targeted) {
                    if (released(tp, before, after)) driver.releasedWhileTargeted.add(tp);
                }
            }
            Set<TopicPartition> keptAfterFailedCallback = driver.async.partitionsKeptAfterFailedAssignCallback();
            for (TopicPartition tp : held) {
                if (!released(tp, before, after)) continue;
                if (keptAfterFailedCallback.contains(tp)) {
                    violation("failed-assign-callback-keeps-partitions", tp + " released from " + driver.name + " by a heartbeat at " +
                        "epoch " + request.memberEpoch() + " that does not report it: its onPartitionsAssigned threw after the " +
                        "reconciliation assigned it in the subscription state, and the failed reconciliation keeps it assigned there " +
                        "but not in the current assignment of the member; client " + driver.consumer + " " + driver.async.state());
                    continue;
                }
                String kind = request.memberEpoch() == 0 ? "join" : "heartbeat";
                boolean stale = driver.consumer.memberEpoch() != request.memberEpoch() || driver.async.state() == MemberState.JOINING;
                violation(stale ? "released-by-stale-" + kind : "released-while-held",
                    tp + " released from " + driver.name + " by a " + kind + " at epoch " + request.memberEpoch() +
                    " with owned " + (request.topicPartitions() == null ? "null" : describe(request.topicPartitions())) +
                    "; client " + driver.consumer + " target " + driver.target +
                    " reconciling=" + driver.async.reconciliationInProgress());
            }
        }

        private boolean released(TopicPartition tp, ConsumerGroupMember before, ConsumerGroupMember after) {
            for (Uuid topicId : cluster.idsOf(tp.topic())) {
                if (owns(before, topicId, tp.partition()) && !owns(after, topicId, tp.partition())) return true;
            }
            return false;
        }

        /**
         * Checks the commits with no epoch (-1) of the consumers of the consumer protocol: a
         * consumer that uses group management sends one after its member left the group, was
         * fenced or went stale, and the coordinator accepts it when the group has no members or
         * does not exist. A consumer that assigned its partitions manually commits with -1 too, as
         * a commit from outside the group.
         */
        private void checkCommitWithoutEpoch(OffsetCommitRequestData request, OffsetCommitResponseData response, Optional<ConsumerGroup> group) {
            if (request.memberId().isEmpty()) return;
            Driver committer = drivers.stream().filter(d -> d.async != null && d.consumer.memberId().equals(request.memberId()))
                .findFirst().orElse(null);
            if (committer == null) return;
            if (currentToken != null && currentToken.inFlight().manualAtSend) {
                count("commit-from-outside-the-group:manual-assignment");
                return;
            }
            Set<String> accepted = new TreeSet<>();
            for (OffsetCommitResponseData.OffsetCommitResponseTopic topic : response.topics()) {
                for (OffsetCommitResponseData.OffsetCommitResponsePartition partition : topic.partitions()) {
                    if (partition.errorCode() == Errors.NONE.code()) accepted.add(topic.name() + "-" + partition.partitionIndex());
                }
            }
            if (accepted.isEmpty()) return;
            String state = group.map(g -> "the consumer group has no members").orElse(coordinator.classicGroup(GROUP_ID)
                .map(g -> "the classic group is " + g.currentState()).orElse("the group does not exist"));
            violation("commit-without-epoch-accepted", committer.name + " commits " + accepted + " with member id " +
                shortId(request.memberId()) + " and no epoch (-1) while its member is " + committer.async.state() + " at epoch " +
                committer.consumer.memberEpoch() + ": the coordinator accepts it as a commit from outside the group because " + state +
                (currentRequestAbandoned ? ", in a request the client gave up on" : ""));
        }

        /**
         * Checks that a member does not commit a partition of a deleted topic under the topic
         * created again with the same name: the client consumed the partition of the topic id
         * that it reconciled, and the broker or the client resolves the name to the new id.
         *
         * @return True if the commit is one.
         */
        private boolean committedDeletedTopic(String committer, ConsumerGroupMember member, String topic, Uuid storedId, int partition,
                                              OffsetCommitRequestData request) {
            Driver driver = drivers.stream().filter(d -> d.name.equals(committer)).findFirst().orElse(null);
            if (driver == null) return false;
            List<Uuid> ids = cluster.idsOf(topic);
            Optional<Uuid> consumed;
            String holder;
            if (driver.async != null) {
                // The partition of the topic id that the client reconciled.
                Map<Uuid, SortedSet<Integer>> reconciled = driver.async.currentAssignment();
                if (reconciled.getOrDefault(storedId, Collections.emptySortedSet()).contains(partition)) return false;
                consumed = ids.stream().filter(id -> !id.equals(storedId) &&
                    reconciled.getOrDefault(id, Collections.emptySortedSet()).contains(partition)).findFirst();
                holder = "that it reconciled";
            } else {
                // A classic member of a consumer group holds the partitions of its member, which
                // change only when it joins again.
                if (member == null || owns(member, storedId, partition)) return false;
                consumed = ids.stream().filter(id -> !id.equals(storedId) && owns(member, id, partition)).findFirst();
                holder = "that its member owns since its last join";
            }
            if (consumed.isEmpty()) return false;
            violation("commit-of-deleted-topic-stored-under-new-id", committer + " commits " + topic + "-" + partition + " at epoch " +
                request.generationIdOrMemberEpoch() + ", the partition of the deleted topic " + HeartbeatSimCluster.shortId(consumed.get()) +
                " " + holder + ", and the coordinator stores it under the topic created again " + HeartbeatSimCluster.shortId(storedId) +
                (currentRequestAbandoned ? ", in a request the client gave up on" : ""));
            return true;
        }

        @Override
        public void onStaleTimerFired(String key, long scheduledAtMs, long expiresAtMs, long failedAtMs, String failure) {
            String member = drivers.stream().filter(d -> !d.consumer.memberId().isEmpty() && key.endsWith(d.consumer.memberId()))
                .map(d -> d.name + " (member " + shortId(d.consumer.memberId()) + ")").findFirst().orElse("a member");
            String timer = "the timer " + key + " of " + member + " fires at " + now() + " ms but the shard scheduled it at " +
                (scheduledAtMs - startMs) + " ms" + (expiresAtMs < 0 ? " and cancelled it" : " to expire at " + (expiresAtMs - startMs) + " ms");
            if (failedAtMs >= scheduledAtMs) {
                violation("timer-retry-overrides-newer-timer", timer + ": the write of its previous expiry failed at " +
                    (failedAtMs - startMs) + " ms with " + failure + ", and CoordinatorTimerImpl scheduled the retry over the newer timer");
            } else {
                violation("stale-timer-fired", timer + (failedAtMs < 0 ? "" : "; the last failed write was at " + (failedAtMs - startMs) + " ms"));
            }
        }

        @Override
        public void onOffsetCommit(OffsetCommitRequestData request, OffsetCommitResponseData response, Optional<ConsumerGroup> group) {
            String committerName = drivers.stream().filter(d -> !request.memberId().isEmpty() && d.consumer.memberId().equals(request.memberId()))
                .map(d -> d.name).findFirst().orElse(request.memberId());
            ConsumerGroupMember committerMember = group.map(g -> g.members().get(request.memberId())).orElse(null);
            // The accepted commits, by the topic id that the coordinator stores them under. A write
            // that times out stays in the log, so the commit counts from its validation.
            for (OffsetCommitResponseData.OffsetCommitResponseTopic topic : response.topics()) {
                Uuid topicId = !topic.topicId().equals(Uuid.ZERO_UUID) ? topic.topicId() : cluster.topicId(topic.name()).orElse(Uuid.ZERO_UUID);
                if (topicId.equals(Uuid.ZERO_UUID)) continue;
                for (OffsetCommitResponseData.OffsetCommitResponsePartition partition : topic.partitions()) {
                    if (partition.errorCode() != Errors.NONE.code()) continue;
                    boolean ofDeletedTopic = request.generationIdOrMemberEpoch() >= 0 &&
                        committedDeletedTopic(committerName, committerMember, topic.name(), topicId, partition.partitionIndex(), request);
                    lastCommits.put(topic.name() + "-" + partition.partitionIndex(), new CommitEntry(now(), topicId, committerName, ofDeletedTopic));
                }
            }
            // The coordinator accepts the commit of a member only for the partitions that the member
            // owns: assigned or pending revocation. Commits with a negative epoch come from outside
            // the group (an admin client, or a consumer that left), which only empty groups accept.
            if (request.generationIdOrMemberEpoch() < 0) {
                count("commit-from-outside-the-group");
                checkCommitWithoutEpoch(request, response, group);
                return;
            }
            // A classic group checks the generation of the commit, not the partitions.
            if (group.isEmpty()) return;
            ConsumerGroupMember member = group.map(g -> g.members().get(request.memberId())).orElse(null);
            String committer = drivers.stream().filter(d -> d.consumer.memberId().equals(request.memberId()))
                .map(d -> d.name).findFirst().orElse(request.memberId());
            for (OffsetCommitResponseData.OffsetCommitResponseTopic topic : response.topics()) {
                Uuid topicId = !topic.topicId().equals(Uuid.ZERO_UUID) ? topic.topicId() :
                    cluster.topicId(topic.name()).orElse(Uuid.ZERO_UUID);
                for (OffsetCommitResponseData.OffsetCommitResponsePartition partition : topic.partitions()) {
                    if (partition.errorCode() != Errors.NONE.code()) continue;
                    if (owns(member, topicId, partition.partitionIndex())) continue;
                    if (lastCommits.getOrDefault(topic.name() + "-" + partition.partitionIndex(), NO_COMMIT).ofDeletedTopic()) continue;
                    String owner = group.flatMap(g -> g.members().values().stream()
                        .filter(m -> owns(m, topicId, partition.partitionIndex()))
                        .map(m -> drivers.stream().filter(d -> d.consumer.memberId().equals(m.memberId())).map(d -> d.name)
                            .findFirst().orElse(m.memberId()))
                        .findFirst()).orElse("nobody");
                    violation("commit-not-owned", committer + " committed " + topic.name() + "-" + partition.partitionIndex() +
                        " at epoch " + request.generationIdOrMemberEpoch() + " (member " +
                        (member == null ? "unknown" : "epoch " + member.memberEpoch()) + ") while owned by " + owner +
                        (currentRequestAbandoned ? ", in a request the client gave up on" : ""));
                }
            }
        }
    }

    /**
     * What the compaction driver needs from the simulation.
     */
    private final class CompactionEnv implements HeartbeatSimCompaction.Env {
        @Override
        public void schedule(long delayMs, String description, Runnable action) {
            HeartbeatSimulation.this.schedule(delayMs, description, action);
        }

        @Override
        public long now() {
            return HeartbeatSimulation.this.now();
        }

        @Override
        public void trace(String line) {
            HeartbeatSimulation.this.trace(line);
        }

        @Override
        public void count(String stat, int amount) {
            if (amount > 0) stats.merge(stat, amount, Integer::sum);
        }

        @Override
        public void violation(String kind, String detail) {
            HeartbeatSimulation.this.violation(kind, detail);
        }

        @Override
        public void internalError(String description, Throwable error) {
            hooks.onInternalError(description, error);
        }
    }

    private void markLeaveAppendFailure(String operation) {
        Matcher matcher = Pattern.compile("^(C\\d+) (CONSUMER_GROUP_HEARTBEAT epoch -[12]|LEAVE_GROUP)$").matcher(operation);
        if (matcher.matches()) {
            drivers.stream().filter(d -> d.name.equals(matcher.group(1))).forEach(d -> d.leaveAppendFailed = true);
        }
    }

    private void failover() {
        count("fault:failover");
        long electionDelay = rng.nextInt(2000);
        int node = rng.nextInt(NUM_BROKERS);
        long loadDuration = rng.nextInt(2000);
        // The previous leader may learn late that it lost the partition, or the failover may
        // follow the failure of its log directory.
        long deposedMs = runtimeRng.nextDouble() < params.deposedProbability ? 1 + runtimeRng.nextInt(3000) : 0;
        boolean logDirFailure = runtimeRng.nextDouble() < params.logDirFailureProbability;
        long detectionMs = runtimeRng.nextInt(1000);
        if (logDirFailure) {
            count("fault:log-dir-failure");
            int failed = coordinator.coordinatorNodeId();
            coordinator.failLogDir();
            // The replica of the failed log directory is offline: another broker leads.
            int next = node == failed ? (failed + 1) % NUM_BROKERS : node;
            schedule(detectionMs, "failover after the log directory failure", () -> {
                if (coordinator.coordinatorNodeId() == failed) failover(next, electionDelay, loadDuration, 0);
            });
            return;
        }
        if (deposedMs > 0) count("fault:deposed-leader");
        failover(node, electionDelay, loadDuration, deposedMs);
    }

    private void failover(int node, long electionDelay, long loadDuration, long deposedMs) {
        trace("coordinator fails over from node " + coordinator.coordinatorNodeId() + " (log end " + coordinator.logEndOffset() +
            ", high watermark " + coordinator.highWatermark() + "); node " + node + " elected in " + electionDelay +
            " ms, loads in " + loadDuration + " ms");
        coordinator.failover(node, electionDelay, loadDuration, deposedMs, candidates -> candidates.get(runtimeRng.nextInt(candidates.size())));
    }

    private long networkDelayMs() {
        if (scripted) return 1;
        if (chaos) {
            if (rng.nextDouble() < params.verySlowNetwork) return params.requestTimeoutMs + rng.nextInt(10_000);
            if (rng.nextDouble() < params.slowNetwork) return 50 + rng.nextInt(1000);
        }
        return 1 + rng.nextInt(3);
    }

    // ---------------------------------------------------------------------------------------------
    // Workload.
    // ---------------------------------------------------------------------------------------------

    private Set<String> subscriptionFor() {
        List<String> topics = new ArrayList<>(params.topics.keySet());
        if (topics.size() == 1 || rng.nextInt(3) > 0) return new TreeSet<>(topics);
        return new TreeSet<>(Set.of(topics.get(rng.nextInt(topics.size()))));
    }

    /**
     * What a consumer subscribes to: topic names or a pattern.
     *
     * @param topics  The topic names, empty for a pattern.
     * @param pattern The pattern, or null.
     * @param re2j    True if the pattern is a SubscriptionPattern that the coordinator resolves,
     *                false if it is a java.util.regex.Pattern that the client resolves.
     */
    record ClientSubscription(Set<String> topics, String pattern, boolean re2j) {
        static ClientSubscription topics(Set<String> topics) {
            return new ClientSubscription(topics, null, false);
        }

        static ClientSubscription pattern(String pattern, boolean re2j) {
            return new ClientSubscription(Set.of(), pattern, re2j);
        }

        boolean isPattern() {
            return pattern != null;
        }

        /** The subscription of a consumer of the protocol: the classic protocol has no SubscriptionPattern. */
        ClientSubscription forProtocol(String protocol) {
            return re2j && protocol.equals("classic") ? pattern(pattern, false) : this;
        }

        @Override
        public String toString() {
            return pattern == null ? topics.toString() : (re2j ? "SubscriptionPattern(" : "Pattern(") + pattern + ")";
        }
    }

    /**
     * @return What a consumer of the protocol subscribes to. Without topic changes and patterns,
     *         the topics of the run.
     */
    private ClientSubscription drawSubscription(String protocol) {
        if (params.patternProbability > 0 && coverageRng.nextDouble() < params.patternProbability) {
            String pattern = Params.PATTERNS.get(coverageRng.nextInt(Params.PATTERNS.size()));
            return ClientSubscription.pattern(pattern, protocol.equals("consumer") && coverageRng.nextDouble() < params.re2jProbability);
        }
        if (!params.changesTopics()) return ClientSubscription.topics(subscriptionFor());
        // The topics that exist, or topics that may not exist yet or any more.
        Set<String> live = cluster.topicNames();
        if (!live.isEmpty() && coverageRng.nextInt(3) > 0) return ClientSubscription.topics(live);
        Set<String> topics = new TreeSet<>();
        int count = 1 + coverageRng.nextInt(2);
        for (int i = 0; i < count; i++) topics.add(Params.TOPIC_NAMES.get(coverageRng.nextInt(Params.TOPIC_NAMES.size())));
        return ClientSubscription.topics(topics);
    }

    /**
     * @return A new subscription of the same kind as the current one, so that the consumer does
     *         not need to unsubscribe first.
     */
    private ClientSubscription drawSubscriptionChange(Driver d) {
        if (d.pattern == null) {
            if (!params.changesTopics()) return ClientSubscription.topics(subscriptionFor());
            for (int attempt = 0; attempt < 5; attempt++) {
                ClientSubscription drawn = drawSubscription(d.consumer.protocol());
                if (!drawn.isPattern()) return drawn;
            }
            return ClientSubscription.topics(d.subscription);
        }
        return ClientSubscription.pattern(Params.PATTERNS.get(coverageRng.nextInt(Params.PATTERNS.size())), d.re2j);
    }

    private List<Driver> running() {
        return drivers.stream().filter(d -> !d.consumer.isClosed() && !d.stopping).toList();
    }

    /**
     * Every second of the faulty phase, draws the workload and the faults of that second.
     */
    private void chaosTick() {
        if (!chaos) return;
        workloadTick();
        if (params.changesTopics() && coverageRng.nextDouble() < params.topicChangePerSecond) randomTopicChange();
        pickRunning(params.disconnectPerSecond).ifPresent(d -> {
            if (coordinator.coordinatorNodeId() >= 0) {
                count("fault:disconnect");
                String destination = "+" + coordinator.coordinatorNodeId();
                trace(d.name + " disconnects from " + destination);
                d.disconnect(destination);
            }
        });
        if (coordinator.status() != HeartbeatSimCoordinator.Status.NONE && rng.nextDouble() < params.failoverPerSecond) {
            failover();
        }
        double lag = runtimeRng.nextDouble();
        long lagMs = 1000 + runtimeRng.nextInt(8000);
        double stall = runtimeRng.nextDouble();
        long stallMs = 10 + runtimeRng.nextInt(990);
        if (lag < params.slowReplication) {
            count("fault:lagging-follower");
            coordinator.lagReplication(lagMs);
        }
        if (stall < params.stallPerSecond) {
            count("fault:stall");
            coordinator.stall(stallMs);
        }
        if (params.deleteGroupPerSecond > 0 && adminRng.nextDouble() < params.deleteGroupPerSecond) deleteGroup();
        schedule(1000, "chaos tick", this::chaosTick);
    }

    /**
     * Creates, deletes, grows or reassigns a topic. A deleted topic may be created again under the
     * same name with a new id.
     */
    private void randomTopicChange() {
        List<String> live = new ArrayList<>(cluster.topicNames());
        List<String> absent = new ArrayList<>(Params.TOPIC_NAMES);
        absent.removeAll(live);
        int kind = coverageRng.nextInt(4);
        // Keep a topic at least.
        if (kind == 1 && live.size() <= 1) kind = 0;
        if (kind != 0 && live.isEmpty()) kind = 0;
        if (kind == 0 && absent.isEmpty()) kind = 1;
        HeartbeatSimCluster.Change change;
        switch (kind) {
            case 0: {
                String name = absent.get(coverageRng.nextInt(absent.size()));
                count(cluster.idsOf(name).isEmpty() ? "topic:create" : "topic:recreate");
                change = cluster.createTopic(name, new Uuid(coverageRng.nextLong(), coverageRng.nextLong()), 1 + coverageRng.nextInt(6),
                    1 + coverageRng.nextInt(params.maxReplicationFactor), coverageRng, 0);
                break;
            }
            case 1:
                count("topic:delete");
                change = cluster.deleteTopic(live.get(coverageRng.nextInt(live.size())));
                break;
            case 2: {
                String name = live.get(coverageRng.nextInt(live.size()));
                int partitions = cluster.partitionCount(name);
                if (partitions >= 8) return;
                count("topic:grow");
                change = cluster.addPartitions(name, partitions + 1 + coverageRng.nextInt(2));
                break;
            }
            default: {
                String name = live.get(coverageRng.nextInt(live.size()));
                count("topic:reassign");
                change = cluster.reassign(name, coverageRng.nextInt(cluster.partitionCount(name)));
                break;
            }
        }
        applyTopicChange(change);
    }

    private void applyTopicChange(HeartbeatSimCluster.Change change) {
        trace("controller: " + change.description() + "; topics now " + cluster);
        coordinator.onMetadataUpdate(change);
        checkUnawareLeaderMissesTopicChange(change);
        checkDowngradeLeaderMissesTopicChange(change);
    }

    /**
     * Checks that a classic group converted from a consumer group without a rebalance rebalances
     * when the partitions of a topic that it subscribes to change: its leader watches the
     * metadata only if a JoinGroup response told it that it leads.
     */
    private void checkDowngradeLeaderMissesTopicChange(HeartbeatSimCluster.Change change) {
        if (downgradeLeaderMemberId == null || coordinator.consumerGroup(GROUP_ID).isPresent()) return;
        String[] words = change.description().split(" ");
        if (words[0].equals("reassign")) return;
        ClassicGroup group = coordinator.classicGroup(GROUP_ID).orElse(null);
        if (group == null || group.generationId() != downgradeLeaderGeneration || !group.isLeader(downgradeLeaderMemberId) ||
            !group.isInState(ClassicGroupState.STABLE) || group.protocolName().isEmpty()) {
            return;
        }
        Optional<Driver> leader = drivers.stream().filter(d -> !d.consumer.isClosed() && d.consumer.memberId().equals(downgradeLeaderMemberId))
            .findFirst();
        if (leader.isEmpty() || !(leader.get().consumer instanceof SimClassicConsumer consumer) || consumer.isGroupLeader()) return;
        Set<String> subscribed = new TreeSet<>();
        for (ClassicGroupMember member : group.allMembers()) {
            try {
                subscribed.addAll(ConsumerProtocol.deserializeSubscription(ByteBuffer.wrap(member.metadata(group.protocolName().get()))).topics());
            } catch (RuntimeException e) {
                // A member without readable metadata for the protocol subscribes to nothing known.
            }
        }
        if (!subscribed.contains(words[1])) return;
        // A member subscribed to a pattern that matches a created or deleted topic sees its
        // subscription change and joins again.
        if ((words[0].equals("create") || words[0].equals("delete")) && drivers.stream().anyMatch(d -> d.async == null &&
            d.pattern != null && !d.consumer.isClosed() && group.hasMember(d.consumer.memberId()) &&
            Pattern.compile(d.pattern).matcher(words[1]).matches())) {
            return;
        }
        downgradeLeaderMissedChangeGeneration = group.generationId();
        violation("downgrade-leader-unaware", leader.get().name + " leads generation " + group.generationId() + " of the classic " +
            "group converted from the consumer group by a JoinGroup whose response named no leader: no member rebalances for '" +
            change.description() + "'");
    }

    /**
     * Checks that a stable classic group rebalances when the partitions of a topic that it
     * subscribes to change: its leader watches the metadata, unless it is a static member that
     * joined again with a JoinGroup below version 9, whose response named the previous leader
     * (KAFKA-13435), so no member rebalances.
     */
    private void checkUnawareLeaderMissesTopicChange(HeartbeatSimCluster.Change change) {
        if (unawareLeaderMemberId == null || coordinator.consumerGroup(GROUP_ID).isPresent()) return;
        String[] words = change.description().split(" ");
        if (words[0].equals("reassign")) return;
        ClassicGroup group = coordinator.classicGroup(GROUP_ID).orElse(null);
        if (group == null || group.generationId() != unawareLeaderGeneration || !group.isLeader(unawareLeaderMemberId) ||
            !group.isInState(ClassicGroupState.STABLE) || group.protocolName().isEmpty()) {
            return;
        }
        Set<String> subscribed = new TreeSet<>();
        for (ClassicGroupMember member : group.allMembers()) {
            try {
                subscribed.addAll(ConsumerProtocol.deserializeSubscription(ByteBuffer.wrap(member.metadata(group.protocolName().get()))).topics());
            } catch (RuntimeException e) {
                // A member without readable metadata for the protocol subscribes to nothing known.
            }
        }
        if (!subscribed.contains(words[1])) return;
        // A member subscribed to a pattern that matches a created or deleted topic sees its
        // subscription change and joins again.
        if ((words[0].equals("create") || words[0].equals("delete")) && drivers.stream().anyMatch(d -> d.async == null &&
            d.pattern != null && !d.consumer.isClosed() && group.hasMember(d.consumer.memberId()) &&
            Pattern.compile(d.pattern).matcher(words[1]).matches())) {
            return;
        }
        skippedAssignmentGeneration = group.generationId();
        violation("static-leader-unaware-before-v9", memberName(unawareLeaderMemberId) + " leads generation " + group.generationId() +
            " of the stable classic group but its JoinGroup response, below version 9, named the previous leader: no member " +
            "rebalances for '" + change.description() + "'");
    }

    private void workloadTick() {
        pickRunning(params.crashPerSecond).ifPresent(d -> {
            trace(d.name + " crashes");
            count("workload:crash");
            d.consumer.crash();
            maybeRestart(d);
        });
        pickRunning(params.closePerSecond).ifPresent(d -> {
            count("workload:close");
            d.actions.add(d::close);
            maybeRestart(d);
        });
        if (running().size() < params.maxConsumers && rng.nextDouble() < params.startPerSecond) {
            count("workload:start");
            // The subscription before the protocol, in the order of the runs without the client
            // features.
            ClientSubscription subscription = drawSubscription("consumer");
            String protocol = drawProtocol(params.startClassicProbability);
            startConsumer(null, subscription.forProtocol(protocol), 0, protocol, null);
        }
        pickRunning(params.unsubscribePerSecond).ifPresent(d -> {
            count("workload:unsubscribe");
            d.actions.add(d::unsubscribe);
            if (d.manualAssigner) {
                // The application assigns partitions manually until it subscribes again.
                Set<TopicPartition> partitions = drawManualAssignment();
                if (!partitions.isEmpty()) {
                    count("workload:assign");
                    d.actions.add(() -> d.assign(partitions));
                }
            }
            ClientSubscription subscription = drawSubscription(d.consumer.protocol());
            schedule(1000 + rng.nextInt(10_000), "resubscribe", () -> d.actions.add(() -> d.subscribe(subscription)));
        });
        pickRunning(params.changeSubscriptionPerSecond).ifPresent(d -> {
            count("workload:change-subscription");
            ClientSubscription subscription = drawSubscriptionChange(d);
            d.actions.add(() -> d.subscribe(subscription));
        });
        pickRunning(params.longProcessingPerSecond).ifPresent(d -> {
            count("workload:long-processing");
            d.longProcessing = true;
        });
    }

    /**
     * @return A running consumer drawn at random, with the given probability.
     */
    /**
     * An admin deletes the group: the running consumers unsubscribe, the admin deletes the group a
     * few seconds later, and the consumers subscribe again. A consumer of the consumer protocol
     * keeps its member id, so the new group has members with the ids of the deleted one.
     */
    private void deleteGroup() {
        List<Driver> members = running();
        if (deletingGroup || members.isEmpty()) return;
        deletingGroup = true;
        count("workload:delete-group");
        trace("the admin deletes the group: the consumers unsubscribe first");
        Map<Driver, ClientSubscription> subscriptions = new LinkedHashMap<>();
        for (Driver d : members) {
            subscriptions.put(d, d.clientSubscription());
            d.actions.add(d::unsubscribe);
        }
        schedule(1000 + adminRng.nextInt(4000), "delete group", () -> coordinator.deleteGroup(coordinator.coordinatorNodeId(), GROUP_ID, error -> {
            count("admin-delete-group:" + error);
            trace("the admin deletes the group -> " + error);
            schedule(500 + adminRng.nextInt(3000), "subscribe after the deletion", () -> {
                deletingGroup = false;
                // The same subscription, by topics or by pattern, whatever the consumer subscribed to since.
                subscriptions.forEach((d, subscription) -> {
                    if (!d.consumer.isClosed() && !d.stopping && (subscription.isPattern() || !subscription.topics().isEmpty())) {
                        d.actions.add(() -> d.subscribe(subscription));
                    }
                });
            });
        }));
    }

    /**
     * @return Partitions of the topics that exist, for a manual assignment.
     */
    private Set<TopicPartition> drawManualAssignment() {
        Set<TopicPartition> partitions = new HashSet<>();
        for (String topic : cluster.topicNames()) {
            for (int p = 0; p < cluster.partitionCount(topic); p++) {
                if (applicationRng.nextInt(3) == 0) partitions.add(new TopicPartition(topic, p));
            }
        }
        return partitions;
    }

    private Optional<Driver> pickRunning(double probability) {
        List<Driver> running = running();
        if (running.isEmpty() || rng.nextDouble() >= probability) return Optional.empty();
        return Optional.of(running.get(rng.nextInt(running.size())));
    }

    private void maybeRestart(Driver d) {
        if (rng.nextDouble() < 0.7) {
            long delay = 500 + rng.nextInt(params.sessionTimeoutMs * 2);
            ClientSubscription subscription = d.clientSubscription();
            String instanceId = d.instanceId;
            // A rolling upgrade or downgrade restarts the consumer with the other protocol.
            String protocol = d.consumer.protocol();
            double switchProbability = protocol.equals("classic") ? params.toConsumerOnRestart : params.toClassicOnRestart;
            if (switchProbability > 0 && rng.nextDouble() < switchProbability) {
                protocol = protocol.equals("classic") ? "consumer" : "classic";
            }
            String restartProtocol = protocol;
            schedule(delay, "restart", () -> {
                if (!chaos) return;
                trace("restart of " + d.name + (instanceId != null ? " as " + instanceId : "") + " with the " +
                    restartProtocol + " protocol");
                startConsumer(instanceId, subscription.forProtocol(restartProtocol), 0, restartProtocol, d);
            });
        }
    }

    private void snapshot() {
        for (Driver d : drivers) {
            if (d.consumer.isClosed()) continue;
            trace("state " + d.consumer + " " + d.consumer.networkState() + " lastNetworkRun=" + (d.lastNetworkRunMs - startMs) +
                " nextNetworkRun=" + (d.nextNetworkRunMs == Long.MAX_VALUE ? "none" : String.valueOf(d.nextNetworkRunMs - startMs)) +
                " nextAppStep=" + (d.nextAppStepMs == Long.MAX_VALUE ? "none" : String.valueOf(d.nextAppStepMs - startMs)));
        }
        schedule(10_000, "snapshot", this::snapshot);
    }

    private void endChaos() {
        chaos = false;
        trace("end of chaos");
        snapshot();
        for (Driver d : drivers) {
            d.longProcessing = false;
            if (!d.consumer.isClosed() && !d.stopping && !d.subscribed()) {
                ClientSubscription subscription = drawSubscription(d.consumer.protocol());
                d.actions.add(() -> d.subscribe(subscription));
            }
        }
    }

    /**
     * Starts a consumer.
     *
     * @param previous The consumer that this one restarts, or null.
     */
    private void startConsumer(String instanceId, ClientSubscription subscription, long delayMs, String protocol, Driver previous) {
        startConsumer("C" + (++consumerCounter), instanceId, subscription, delayMs, protocol, previous, Map.of(), null);
    }

    /**
     * @param given The settings of a classic consumer, or null to draw them.
     */
    private Driver startConsumer(
        String name,
        String instanceId,
        ClientSubscription subscription,
        long delayMs,
        String protocol,
        Driver previous,
        Map<String, Object> extraConfigs,
        ClassicConfig given
    ) {
        return startConsumer(name, instanceId, subscription, delayMs, protocol, previous, extraConfigs, given, null, null);
    }

    /**
     * @param options The options of a consumer of the consumer protocol, or null to draw them.
     * @param setup   Sets the behaviors of the application on the driver of a scripted scenario, or null.
     */
    private Driver startConsumer(
        String name,
        String instanceId,
        ClientSubscription subscription,
        long delayMs,
        String protocol,
        Driver previous,
        Map<String, Object> extraConfigs,
        ClassicConfig given,
        SimConsumer.Options options,
        Consumer<Driver> setup
    ) {
        if (instanceId == null && rng.nextDouble() < params.staticProbability) {
            instanceId = "instance-" + name;
        }
        boolean classic = protocol.equals("classic");
        ClassicConfig classicConfig = given != null ? given : classic ? drawClassicConfig(instanceId) : ClassicConfig.defaults(params);
        Map<String, Object> configs = new HashMap<>();
        configs.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        configs.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, params.autoCommit());
        configs.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, params.autoCommitIntervalMs);
        configs.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, classicConfig.maxPollIntervalMs());
        configs.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, params.requestTimeoutMs);
        configs.put(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG, params.retryBackoffMs);
        configs.put(ConsumerConfig.RETRY_BACKOFF_MAX_MS_CONFIG, params.retryBackoffMs);
        configs.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 30_000);
        if (instanceId != null) configs.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId);
        drawClientConfigs(configs, classic, previous);
        configs.putAll(extraConfigs);
        String memberId = classic ? "" : new Uuid(rng.nextLong(), rng.nextLong()).toString();
        List<String> assignors = classic ? drawClassicAssignors() : List.of();
        // In the franz-go runs, a consumer with two protocols behaves like franz-go.
        boolean franzGoLike = "franz-go".equals(params.classicAssignorDraw) && assignors.size() == 2;
        if (classic) addClassicConfigs(configs, franzGoLike ? List.of("cooperative-sticky") : assignors, classicConfig);
        Driver driver = new Driver(name, instanceId);
        driver.classicConfig = classicConfig;
        driver.leaveWithInstanceId = classic && instanceId != null && !scripted && classicRng.nextInt(4) == 0;
        driver.classicAssignors = assignors;
        driver.franzGoLike = franzGoLike;
        String driverInstanceId = instanceId;
        driver.instanceRunningAtStart = instanceId != null &&
            drivers.stream().anyMatch(d -> driverInstanceId.equals(d.instanceId) && !d.consumer.isClosed());
        if (params.commitMode.equals("manual")) drawCommitStyle(driver);
        if (!classic) drawApplication(driver, configs);
        if (setup != null) setup.accept(driver);
        if (driver.noListener && driver.commitStyle.endsWith("tracked")) {
            // An application without a listener does not learn which partitions it lost: it
            // commits the consumed positions.
            driver.commitStyle = driver.commitStyle.replace("tracked", "consumed");
            driver.commitsAfterRevocation = false;
        }
        if (classic) {
            driver.consumer = new SimClassicConsumer(name, time, configs, cluster.fullMetadataResponse(), driver);
        } else {
            SimConsumer.Options consumerOptions = options != null ? options : new SimConsumer.Options(!driver.noListener, driver.fetchBuffer);
            driver.noListener = !consumerOptions.rebalanceListener();
            driver.fetchBuffer = consumerOptions.fetchBuffer();
            driver.async = new SimConsumer(name, memberId, time, configs, cluster.fullMetadataResponse(), driver, consumerOptions);
            driver.consumer = driver.async;
        }
        driver.remoteAssignor = (String) configs.get(ConsumerConfig.GROUP_REMOTE_ASSIGNOR_CONFIG);
        driver.rack = (String) configs.get(ConsumerConfig.CLIENT_RACK_CONFIG);
        driver.subscription = subscription.topics();
        driver.pattern = subscription.pattern();
        driver.re2j = subscription.re2j();
        drivers.add(driver);
        trace("start " + name + (classic ? " (classic)" : " member " + memberId.substring(0, 4)) +
            (classic && params.classicAssignorDraw != null ? " assignors " + assignors + (franzGoLike ? " like franz-go" : "") : "") +
            (classic && (given != null || !scripted) ? " " + classicConfig : "") +
            (instanceId != null ? " instance " + instanceId : "") +
            (driver.remoteAssignor != null ? " remote assignor " + driver.remoteAssignor : "") +
            (driver.rack != null ? " rack " + driver.rack : "") + driver.applicationString() + " subscribing to " + subscription);
        driver.actions.add(() -> driver.subscribe(subscription));
        driver.scheduleAppStep(delayMs);
        driver.scheduleNetworkRun(delayMs);
        return driver;
    }

    /**
     * Draws the configs of a consumer that starts: group.remote.assignor (consumer protocol),
     * client.rack and metadata.max.age.ms. A restarted consumer keeps its assignor and its rack
     * with a probability of one half.
     */
    private void drawClientConfigs(Map<String, Object> configs, boolean classic, Driver previous) {
        if (!classic && params.remoteAssignors) {
            String assignor;
            if (previous != null && coverageRng.nextBoolean()) {
                assignor = previous.remoteAssignor;
            } else {
                List<String> choices = Arrays.asList(null, "uniform", "range");
                assignor = choices.get(coverageRng.nextInt(choices.size()));
            }
            if (assignor != null) configs.put(ConsumerConfig.GROUP_REMOTE_ASSIGNOR_CONFIG, assignor);
        }
        if (params.clientRackProbability > 0) {
            String rack;
            if (previous != null && coverageRng.nextBoolean()) {
                rack = previous.rack;
            } else if (coverageRng.nextDouble() < params.clientRackProbability) {
                // The rack of a broker, or a rack without brokers.
                List<String> racks = new ArrayList<>(new TreeSet<>(params.brokerRacks.stream().filter(Objects::nonNull).toList()));
                racks.add("r9");
                rack = racks.get(coverageRng.nextInt(racks.size()));
            } else {
                rack = null;
            }
            if (rack != null) configs.put(ConsumerConfig.CLIENT_RACK_CONFIG, rack);
        }
        int maxAgeMs = params.minMetadataMaxAgeMs == params.maxMetadataMaxAgeMs ? params.minMetadataMaxAgeMs :
            params.minMetadataMaxAgeMs + coverageRng.nextInt(params.maxMetadataMaxAgeMs - params.minMetadataMaxAgeMs);
        configs.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, maxAgeMs);
    }

    /**
     * Draws what the application of a consumer of the consumer protocol does, from the
     * probabilities of the run (Params#drawApplications).
     */
    private void drawApplication(Driver driver, Map<String, Object> configs) {
        if (scripted) return;
        driver.wakeups = applicationRng.nextDouble() < params.wakeupProbability;
        driver.interrupts = applicationRng.nextDouble() < params.interruptProbability;
        boolean shortApiTimeout = applicationRng.nextDouble() < params.shortApiTimeoutProbability;
        int apiTimeoutMs = 200 + applicationRng.nextInt(1800);
        driver.throwingCallbacks = applicationRng.nextDouble() < params.throwingCallbackProbability;
        driver.manualAssigner = applicationRng.nextDouble() < params.manualAssignProbability;
        driver.noListener = applicationRng.nextDouble() < params.noListenerProbability;
        driver.fetchBuffer = applicationRng.nextDouble() < params.fetchBufferProbability;
        boolean latency = applicationRng.nextDouble() < params.networkThreadLatencyProbability;
        if (shortApiTimeout) {
            driver.apiTimeoutMs = apiTimeoutMs;
            configs.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, apiTimeoutMs);
        }
        if (latency) driver.networkThreadLatencyMs = 10;
    }

    /**
     * @return The assignors of a classic consumer that starts, in order of preference.
     */
    private List<String> drawClassicAssignors() {
        String draw = params.classicAssignorDraw;
        if (draw == null) return params.classicAssignors;
        if (draw.equals("franz-go")) {
            return rng.nextBoolean() ? List.of("cooperative-sticky") : List.of("range", "cooperative-sticky");
        }
        // The other protocol of a list: sticky goes with cooperative-sticky, the path of the
        // upgrade from the eager sticky assignor, and partial-sticky with the assignor that it
        // extends.
        String other = switch (draw) {
            case "range", "sticky", PartialAssignor.NAME -> "cooperative-sticky";
            default -> "range";
        };
        switch (rng.nextInt(3)) {
            case 0:
                return List.of(draw);
            case 1:
                return List.of(draw, other);
            default:
                return List.of(other, draw);
        }
    }

    /**
     * The configs that only the classic consumer takes.
     */
    private void addClassicConfigs(Map<String, Object> configs, List<String> assignors, ClassicConfig config) {
        configs.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, config.sessionTimeoutMs());
        configs.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, config.heartbeatIntervalMs());
        configs.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, assignors.stream().map(HeartbeatSimClassicClients::assignorClass).toList());
    }

    /**
     * Draws the settings of a classic consumer that starts (HeartbeatSimClassicClients#draw); the
     * scripted scenarios use the defaults unless they give their own.
     */
    private ClassicConfig drawClassicConfig(String instanceId) {
        return scripted ? ClassicConfig.defaults(params) : HeartbeatSimClassicClients.draw(classicRng, params, instanceId);
    }

    /**
     * What the application commits with manual commits.
     */
    private void drawCommitStyle(Driver driver) {
        String[] styles = {"sync-consumed", "async-consumed", "sync-tracked", "async-tracked"};
        if (scripted) {
            // Deterministic in scripted scenarios: odd consumers commit tracked offsets asynchronously,
            // including once after a revocation, even ones commit the consumed positions synchronously.
            String digits = driver.name.replaceAll("\\D", "");
            int number = Integer.parseInt(digits.isEmpty() ? "1" : digits);
            driver.commitStyle = number % 2 == 1 ? "async-tracked" : "sync-consumed";
            driver.commitsAfterRevocation = number % 2 == 1;
        } else {
            driver.commitStyle = styles[rng.nextInt(styles.length)];
            driver.commitsAfterRevocation = driver.commitStyle.endsWith("tracked") && rng.nextInt(3) == 0;
        }
    }

    /**
     * The application of one consumer and its network.
     */
    final class Driver implements SimGroupConsumer.Hooks {
        final String name;
        final String instanceId;
        // Another instance with the same group.instance.id ran when this one started.
        boolean instanceRunningAtStart;
        // The coordinator processed a JoinGroup without member id of a stopped instance with the
        // same group.instance.id, which the network delayed, while this one ran: it replaced the
        // static member of this instance.
        boolean replacedByStoppedInstance;
        SimGroupConsumer consumer;
        // The consumer if it uses the consumer protocol, null otherwise.
        SimConsumer async;
        // The assignors of a classic consumer, as its JoinGroup requests list them.
        List<String> classicAssignors = List.of();
        // The timeouts and the request versions of a classic consumer; the defaults otherwise.
        ClassicConfig classicConfig;
        // The coordinator answered a JoinGroup or a heartbeat with an error that the
        // documentation promises in this case, e.g. the migration policy forbids the conversion:
        // the reason, null otherwise.
        String expectedFailure;
        // The last SyncGroup response gave the consumer an empty assignment: the leader left it out.
        boolean leftOutByLeader;
        // A static classic consumer of a client that puts its group instance id in its LeaveGroup
        // requests (v3+), which the Java client does not.
        boolean leaveWithInstanceId;
        /*
         * A classic consumer like franz-go with range before cooperative-sticky: its range metadata
         * never carries the owned partitions, and it runs cooperatively while the coordinator names
         * cooperative-sticky. The model is the Java consumer with cooperative-sticky only, whose
         * JoinGroup requests list range first. Unlike franz-go, it stays cooperative when the
         * coordinator names range, so its range metadata only drops the owned partitions where
         * franz-go holds partitions that it does not report and the coordinator reads them: in a
         * JoinGroup to a consumer group after the coordinator named cooperative-sticky.
         */
        boolean franzGoLike;
        // A classic group named range to the consumer like franz-go: franz-go would have run eagerly.
        boolean divergedFromFranzGo;
        // The protocol and the member id of the last successful JoinGroup response.
        String joinProtocol;
        String joinMemberId = "";
        // The member ids that the coordinator gave to the JoinGroup requests of the consumer,
        // including those of requests that the consumer gave up on: a JoinGroup without member
        // id before v4 adds a member right away.
        final Set<String> memberIdsGiven = new HashSet<>();
        // The member ids that the JoinGroup requests of the consumer added to the group, including
        // those of requests whose response did not reach the consumer, e.g. a write that timed out.
        final Set<String> memberIdsCreated = new HashSet<>();
        // The type of the group that processed the last successful JoinGroup: classic or consumer.
        String joinGroupType;
        // The coordinator that processed the last successful JoinGroup (HeartbeatSimCoordinator#incarnation).
        int joinIncarnation = -1;
        // The subscriptions of the members, by member id, in the order of the JoinGroup response,
        // when the consumer leads a classic group, and the generation of that response.
        Map<String, List<String>> leaderSubscriptions = Map.of();
        int leaderGeneration = -1;
        // The last successful JoinGroup response named the consumer as the leader.
        boolean toldLeader;
        // The partitions that the sticky assignor of the leader takes as owned by each member,
        // and the generation of each member's claim (-1 for none).
        Map<String, List<TopicPartition>> leaderOwned = Map.of();
        Map<String, Integer> leaderOwnedGenerations = Map.of();
        // The member id of the last JoinGroup response that the coordinator reverted to the
        // previous member of the instance when the write of the JoinGroup timed out.
        String joinRevertedByTimeout = "";
        // When the application stopped on an error, -1 while it runs.
        long stoppedAtMs = -1;
        // A JoinGroup without member id that the static consumer gave up on replaced the member
        // that the consumer runs, with another member id.
        boolean replacedByOwnJoin;
        // group.remote.assignor and client.rack, null if not set.
        String remoteAssignor;
        String rack;
        // The topics that the consumer subscribes to, empty with a pattern.
        Set<String> subscription = Set.of();
        // The pattern that the consumer subscribes to, or null; re2j for a SubscriptionPattern.
        String pattern;
        boolean re2j;
        final Deque<Runnable> actions = new ArrayDeque<>();
        boolean longProcessing;
        boolean stopping;
        // What the application does (Params#drawApplications): wakeup() during some polls,
        // interrupts during some subscribe() and unsubscribe() calls, rebalance callbacks that
        // throw, assign() after unsubscribe(), no rebalance listener, records in the fetches.
        boolean wakeups;
        boolean interrupts;
        boolean throwingCallbacks;
        boolean manualAssigner;
        boolean noListener;
        boolean fetchBuffer;
        // default.api.timeout.ms if the application sets it, 0 otherwise.
        int apiTimeoutMs;
        // How late the network thread handles the events of the application, 0 for within 1 ms.
        int networkThreadLatencyMs;
        // The partitions that the application assigned with assign(), empty otherwise.
        Set<TopicPartition> manual = Set.of();
        // The subscription before the last unsubscribe(), and whether that call returned early.
        ClientSubscription unsubscribedFrom;
        boolean unsubscribeReturnedEarly;
        // The application polls again at once after a WakeupException.
        boolean pollAgainNow;
        // The last call threw an error other than a WakeupException.
        boolean callFailed;
        // The epoch of the response of a heartbeat sent before the member left, which the client applied.
        int staleResponseEpoch = -1;
        // Scripted scenarios: the callbacks that throw the next time they run.
        final Set<String> throwingCallbackMethods = new HashSet<>();
        // The partitions that a rebalance callback that threw released, until they are assigned again.
        final Set<TopicPartition> releasedByFailedCallback = new HashSet<>();
        // Manual commits: what the application commits, and the offsets of the records it processed.
        String commitStyle = "none";
        boolean commitsAfterRevocation;
        boolean commitDue;
        final Map<TopicPartition, Long> processed = new HashMap<>();
        final Set<TopicPartition> releasedButTracked = new HashSet<>();
        long pausedUntilMs;
        int heartbeatsSent;
        boolean leaveAppendFailed;
        final Set<TopicPartition> releasedWhileTargeted = new HashSet<>();
        // The last assignment delivered to the client in a heartbeat response: the target it
        // reconciles towards, until it leaves the group or is fenced.
        Map<Uuid, Set<Integer>> target = Map.of();
        final Set<TopicPartition> callbackOwned = new HashSet<>();
        long lastNetworkRunMs;
        long networkStalledUntilMs;
        long partitionedFromMs = -1;
        long partitionedToMs = -1;
        long scriptedCallbackDurationMs;
        final List<String> callbacks = new ArrayList<>();
        CloseOptions.GroupMembershipOperation closeOperation;
        long nextNetworkRunMs = Long.MAX_VALUE;
        long nextAppStepMs = Long.MAX_VALUE;
        int lastPositiveEpoch;
        final Map<String, Connection> connections = new HashMap<>();
        final List<InFlight> inFlight = new ArrayList<>();

        Driver(String name, String instanceId) {
            this.name = name;
            this.instanceId = instanceId;
        }

        /** @return What the application does, for the trace. */
        String applicationString() {
            List<String> behaviors = new ArrayList<>();
            if (wakeups) behaviors.add("wakeups");
            if (interrupts) behaviors.add("interrupts");
            if (throwingCallbacks) behaviors.add("throwing callbacks");
            if (manualAssigner) behaviors.add("assign after unsubscribe");
            if (noListener) behaviors.add("no listener");
            if (fetchBuffer) behaviors.add("fetch buffer");
            if (apiTimeoutMs > 0) behaviors.add("api timeout " + apiTimeoutMs + " ms");
            if (networkThreadLatencyMs > 0) behaviors.add("network thread latency");
            return behaviors.isEmpty() ? "" : " application " + behaviors;
        }

        /**
         * The version of a request: the latest that the builder allows and that the broker
         * supports, capped at the highest version of the client.
         */
        short version(ClientRequest request) {
            short version = HeartbeatSimulation.version(request);
            Short max = classicConfig == null ? null : classicConfig.maxVersions().get(request.apiKey());
            if (max == null) return version;
            return (short) Math.max(request.requestBuilder().oldestAllowedVersion(), Math.min(version, max));
        }

        // Network thread.

        void scheduleNetworkRun(long delayMs) {
            long at = time.milliseconds() + delayMs;
            if (at >= nextNetworkRunMs) return;
            nextNetworkRunMs = at;
            schedule(delayMs, name + " network thread", () -> {
                if (time.milliseconds() < nextNetworkRunMs) return;
                nextNetworkRunMs = Long.MAX_VALUE;
                networkRun();
            });
        }

        /** The network thread does not run for the duration, e.g. it does not get the CPU. */
        void stallNetworkThread(long durationMs) {
            networkStalledUntilMs = time.milliseconds() + durationMs;
            trace(name + " network thread stalls for " + durationMs + " ms");
        }

        void networkRun() {
            if (consumer.isClosed()) return;
            if (time.milliseconds() < networkStalledUntilMs) {
                scheduleNetworkRun(networkStalledUntilMs - time.milliseconds());
                return;
            }
            lastNetworkRunMs = time.milliseconds();
            // The classic consumer polls its client from both of its threads.
            if (async != null) beforeClientPoll(consumer);
            long waitMs = consumer.backgroundThreadRunOnce();
            pumpRequests();
            observe();
            if (waitMs < 0) {
                scheduleNetworkRun(20 + rng.nextInt(80));
            } else if (waitMs != Long.MAX_VALUE) {
                scheduleNetworkRun(waitMs);
            }
        }

        /**
         * NetworkClient#handleTimedOutRequests: a timed out request closes the connection to its
         * node, which fails all the requests in flight to that node. MockClient only looks at its
         * oldest request and then drops the next one without a response, so the timeouts are
         * handled here before the consumer polls the client.
         */
        @Override
        public void beforeClientPoll(SimGroupConsumer c) {
            long nowMs = time.milliseconds();
            Set<String> timedOut = new LinkedHashSet<>();
            for (ClientRequest request : consumer.client().requests()) {
                if (nowMs - request.createdTimeMs() >= request.requestTimeoutMs()) timedOut.add(request.destination());
            }
            for (String destination : timedOut) {
                Connection connection = connections.remove(destination);
                if (connection != null) connection.closed = true;
                trace(name + " request to " + destination + " timed out");
                consumer.client().disconnect(destination);
            }
        }

        void pumpRequests() {
            // Requests that the client disconnected without a response: the connection is gone.
            Set<ClientRequest> live = Collections.newSetFromMap(new IdentityHashMap<>());
            live.addAll(consumer.client().requests());
            for (InFlight f : inFlight) {
                if (!f.responded && !f.abandoned && !live.contains(f.request)) {
                    f.abandoned = true;
                    Connection connection = f.connection;
                    if (connections.get(connection.destination) == connection) {
                        connections.remove(connection.destination);
                        trace(name + " connection to " + connection.destination + " closed by the client");
                    }
                }
            }
            inFlight.removeIf(f -> f.responded || f.abandoned);

            for (ClientRequest request : consumer.newRequests()) {
                if (request.apiKey() != ApiKeys.FETCH && request.apiKey() != ApiKeys.CONSUMER_GROUP_HEARTBEAT &&
                    request.apiKey() != ApiKeys.OFFSET_COMMIT && request.apiKey() != ApiKeys.HEARTBEAT) {
                    trace(name + " sends " + request.apiKey() + " to " + request.destination());
                }
                Connection connection = connections.computeIfAbsent(request.destination(), dest -> new Connection(this, dest));
                InFlight f = new InFlight(request, connection);
                f.manualAtSend = consumer.manuallyAssigned();
                inFlight.add(f);
                connection.send(f);
            }
        }

        void disconnect(String destination) {
            Connection connection = connections.remove(destination);
            if (connection != null) connection.closed = true;
            consumer.client().disconnect(destination);
            scheduleNetworkRun(0);
        }

        // Application thread.

        void scheduleAppStep(long delayMs) {
            long at = time.milliseconds() + delayMs;
            if (at >= nextAppStepMs) return;
            nextAppStepMs = at;
            schedule(delayMs, name + " application thread", () -> {
                if (time.milliseconds() < nextAppStepMs) return;
                nextAppStepMs = Long.MAX_VALUE;
                appStep();
            });
        }

        /** The application thread does not call the consumer for the duration. */
        void pause(long durationMs) {
            pausedUntilMs = time.milliseconds() + durationMs;
            trace(name + " pauses for " + durationMs + " ms");
        }

        void appStep() {
            if (consumer.isClosed()) return;
            if (time.milliseconds() < pausedUntilMs && !consumer.inCall()) {
                scheduleAppStep(pausedUntilMs - time.milliseconds());
                return;
            }
            if (consumer.inCall()) {
                continueCall();
                return;
            }
            Runnable action = actions.poll();
            if (action != null) {
                action.run();
            } else if (commitDue && !commitStyle.equals("none")) {
                commitDue = false;
                commit();
            } else if (subscribed() || !manual.isEmpty()) {
                long timeoutMs = scripted ? 100 : rng.nextInt(500);
                consumer.poll(timeoutMs);
                maybeWakeupDuringPoll(timeoutMs);
            } else {
                // Not subscribed: the application waits.
                scheduleAppStep(100);
                return;
            }
            scheduleAppStep(0);
        }

        /**
         * Runs one step of the call in progress. When the call returns, the application processes
         * the records before its next step.
         */
        private void continueCall() {
            String call = consumer.currentCall();
            boolean returned = consumer.applicationThreadStep();
            // The classic consumer sends its requests from the application thread too.
            if (async == null) pumpRequests();
            observe();
            if (!returned) {
                if (async == null) {
                    // The call resumes when its wait is over, or when a response arrives.
                    long wakeupMs = consumer.wakeupTimeMs();
                    scheduleAppStep(wakeupMs < 0 ? 1 : Math.max(0, wakeupMs - time.milliseconds()));
                } else {
                    scheduleAppStep(consumer.waiting() ? 1 + rng.nextInt(20) : rng.nextInt(params.retryBackoffMs + 1));
                }
                return;
            }
            if (consumer.isClosed()) {
                trace(name + " closed");
                return;
            }
            if (!call.startsWith("poll")) trace(name + " " + call + " returned");
            long processingMs;
            if (scripted) {
                processingMs = 0;
            } else if (pollAgainNow) {
                pollAgainNow = false;
                processingMs = 0;
            } else if (longProcessing) {
                longProcessing = false;
                processingMs = classicConfig.maxPollIntervalMs() + 1000 + rng.nextInt(classicConfig.maxPollIntervalMs());
                trace(name + " processes for " + processingMs + " ms");
            } else {
                processingMs = rng.nextInt(chaos ? 300 : 100);
            }
            // An application whose call fails at once, e.g. a poll that throws because the
            // consumer is not subscribed, calls the consumer again a millisecond later at least.
            if (callFailed && processingMs == 0) processingMs = 1;
            callFailed = false;
            scheduleAppStep(processingMs);
        }

        /** The application commits after processing the records of a poll. */
        void commit() {
            switch (commitStyle) {
                case "sync-consumed":
                    consumer.commitSync(Optional.empty(), 30_000);
                    break;
                case "async-consumed":
                    consumer.commitAsync(Optional.empty());
                    break;
                case "sync-tracked":
                    consumer.commitSync(Optional.of(trackedOffsets()), 30_000);
                    break;
                case "async-tracked":
                    consumer.commitAsync(Optional.of(trackedOffsets()));
                    break;
                default:
                    throw new IllegalStateException(commitStyle);
            }
        }

        private Map<TopicPartition, OffsetAndMetadata> trackedOffsets() {
            Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
            processed.forEach((tp, offset) -> offsets.put(tp, new OffsetAndMetadata(offset)));
            // An application that processes records asynchronously commits the last records of a
            // revoked partition once, after the revocation.
            releasedButTracked.forEach(processed::remove);
            releasedButTracked.clear();
            return offsets;
        }

        /** The application commits the offsets with commitSync once its current call returns. */
        void commitSyncLater(Map<TopicPartition, Long> offsets) {
            Map<TopicPartition, OffsetAndMetadata> committed = new HashMap<>();
            offsets.forEach((tp, offset) -> committed.put(tp, new OffsetAndMetadata(offset)));
            actions.add(() -> {
                trace(name + " commitSync(" + new TreeMap<>(offsets.entrySet().stream()
                    .collect(Collectors.toMap(e -> e.getKey().toString(), Map.Entry::getValue))) + ")");
                consumer.commitSync(Optional.of(committed), 30_000);
            });
        }

        void subscribe(Set<String> topics) {
            if (consumer.isClosed()) return;
            if (!manual.isEmpty()) {
                // The application unsubscribes from its manual assignment first.
                unsubscribe();
                actions.addFirst(() -> subscribe(topics));
                return;
            }
            subscription = topics;
            pattern = null;
            trace(name + " subscribes to " + topics);
            consumer.subscribe(topics);
            maybeInterrupt("subscribe");
        }

        /** The application assigns the partitions manually with assign(). */
        void assign(Set<TopicPartition> partitions) {
            // The application assigns partitions only while it does not subscribe.
            if (consumer.isClosed() || subscribed()) return;
            subscription = Set.of();
            pattern = null;
            manual = partitions;
            trace(name + " assigns " + new TreeSet<>(partitions.stream().map(TopicPartition::toString).toList()));
            consumer.assign(partitions);
        }

        /**
         * Another thread of the application calls wakeup() during some polls, at a time drawn
         * within the timeout of the poll.
         */
        private void maybeWakeupDuringPoll(long timeoutMs) {
            if (!wakeups || !chaos || applicationRng.nextDouble() >= 0.1) return;
            long delayMs = applicationRng.nextInt((int) timeoutMs + 1);
            schedule(delayMs, name + " wakeup", () -> {
                if (consumer.isClosed()) return;
                count("workload:wakeup");
                trace(name + " wakeup() during " + consumer.currentCall());
                consumer.wakeup();
                scheduleAppStep(0);
            });
        }

        /**
         * Another thread interrupts the application thread during some subscribe() and
         * unsubscribe() calls, at a time drawn in the next 150 ms; an interrupt after the call
         * returned is not sent.
         */
        private void maybeInterrupt(String call) {
            if (!interrupts || !chaos || applicationRng.nextDouble() >= 0.3) return;
            long delayMs = applicationRng.nextInt(150);
            String description = consumer.currentCall();
            schedule(delayMs, name + " interrupt", () -> {
                if (consumer.isClosed() || !consumer.inCall() || !consumer.currentCall().equals(description)) {
                    count("workload:interrupt-after-return");
                    return;
                }
                if (!consumer.interrupt()) {
                    count("workload:interrupt-after-return");
                    return;
                }
                count("workload:interrupt");
                trace(name + " interrupts the application thread in " + description);
                scheduleAppStep(0);
            });
        }

        void subscribe(ClientSubscription subscription) {
            if (consumer.isClosed()) return;
            if (!manual.isEmpty() || subscribed() && (subscription.isPattern() != (pattern != null) ||
                subscription.isPattern() && subscription.re2j() != re2j)) {
                // The consumer subscribes to topics, to a Pattern or to a SubscriptionPattern, one at
                // a time: the application unsubscribes first.
                unsubscribe();
                actions.addFirst(() -> subscribe(subscription));
                return;
            }
            if (!subscription.isPattern()) {
                subscribe(subscription.topics());
                return;
            }
            this.subscription = Set.of();
            pattern = subscription.pattern();
            re2j = subscription.re2j();
            trace(name + " subscribes to " + subscription);
            if (re2j) {
                consumer.subscribe(new SubscriptionPattern(pattern));
            } else {
                consumer.subscribe(Pattern.compile(pattern));
            }
            maybeInterrupt("subscribe");
        }

        boolean subscribed() {
            return pattern != null || !subscription.isEmpty();
        }

        ClientSubscription clientSubscription() {
            return pattern != null ? ClientSubscription.pattern(pattern, re2j) : ClientSubscription.topics(subscription);
        }

        /** @return The topics that exist and that the consumer subscribes to, by name or by pattern. */
        Set<String> subscribedTopics() {
            Set<String> topics = new TreeSet<>();
            Pattern compiled = pattern == null ? null : Pattern.compile(pattern);
            for (String topic : cluster.topicNames()) {
                if (compiled != null ? compiled.matcher(topic).matches() : subscription.contains(topic)) topics.add(topic);
            }
            return topics;
        }

        void unsubscribe() {
            if (consumer.isClosed()) return;
            if (subscribed()) unsubscribedFrom = clientSubscription();
            unsubscribeReturnedEarly = false;
            subscription = Set.of();
            pattern = null;
            manual = Set.of();
            trace(name + " unsubscribes");
            consumer.unsubscribe();
            maybeInterrupt("unsubscribe");
        }

        void close() {
            if (consumer.isClosed()) return;
            CloseOptions.GroupMembershipOperation operation = CloseOptions.GroupMembershipOperation.DEFAULT;
            if (instanceId != null && rng.nextBoolean()) operation = CloseOptions.GroupMembershipOperation.LEAVE_GROUP;
            if (instanceId == null && rng.nextInt(4) == 0) operation = CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP;
            close(operation);
        }

        /** The application calls close with the operation once its current call returns. */
        void closeLater(CloseOptions.GroupMembershipOperation operation) {
            actions.add(() -> close(operation));
        }

        void unsubscribeLater() {
            actions.add(this::unsubscribe);
        }

        void assignLater(Set<TopicPartition> partitions) {
            actions.add(() -> assign(partitions));
        }

        void subscribeLater(Set<String> topics) {
            actions.add(() -> subscribe(topics));
        }

        void close(CloseOptions.GroupMembershipOperation operation) {
            if (consumer.isClosed()) return;
            stopping = true;
            trace(name + " closes with " + operation);
            closeOperation = operation;
            consumer.close(operation, 30_000);
        }

        void observe() {
            int epoch = consumer.memberEpoch();
            if (epoch > 0) {
                // The generation of a classic group goes back after a failover when it was not
                // written yet: the JoinGroup response does not wait for the write.
                if (async != null && lastPositiveEpoch > 0 && epoch < lastPositiveEpoch) {
                    if (lastPositiveEpoch == staleResponseEpoch) {
                        // The epoch that it goes back from came with the response of a heartbeat
                        // sent before the member left (heartbeat-response-applied-after-leave).
                        count("explained:epoch-regression:heartbeat-response-applied-after-leave");
                    } else {
                        violation("epoch-regression", name + " went from epoch " + lastPositiveEpoch + " to " + epoch);
                    }
                }
                lastPositiveEpoch = epoch;
            } else {
                lastPositiveEpoch = 0;
                target = Map.of();
            }
            consumer.drainErrors().forEach(this::onError);
        }

        /**
         * An error thrown to the application.
         */
        private void onError(String error) {
            count("client-error:" + error.split(":")[1].trim());
            if (!error.contains(": WakeupException")) callFailed = true;
            if (instanceId != null && error.contains("UnreleasedInstanceId")) {
                trace(name + " failed: " + error);
            } else if (instanceId != null && error.contains("FencedInstanceIdException") &&
                (otherInstanceOverlapped() || replacedByOwnJoin || hasIssue("static-member-lost-on-failover") ||
                    joinRevertedByTimeout.equals(joinMemberId) && !joinMemberId.isEmpty())) {
                // Two instances with the same group.instance.id fence each other, or a JoinGroup
                // that the consumer gave up on replaces the member that it runs; the application
                // stops on the fatal error.
                trace(name + " stops after: " + error);
                if (async == null) {
                    stopping = true;
                    stoppedAtMs = now();
                    consumer.crash();
                }
            } else if (error.contains("GroupMaxSizeReachedException") && hasIssue("static-rejoin-rejected-full-group")) {
                count("explained:client-error");
                stopAfter(error);
            } else if (expectedFailure != null && (error.contains("GroupIdNotFoundException") ||
                error.contains("InconsistentGroupProtocolException") || error.contains("InvalidSessionTimeoutException") ||
                error.contains("GroupMaxSizeReachedException"))) {
                // The coordinator rejected the consumer as documented: the application stops.
                count("explained:client-error");
                stopAfter(error);
            } else if (leftOutByLeader && error.contains("IllegalStateException") && error.contains("insufficient bytes available to read assignment")) {
                // The Java consumer cannot read an empty assignment; the application stops on the
                // IllegalStateException.
                count("explained:client-error");
                stopAfter(error);
            } else if (instanceId != null && error.contains("FencedInstanceIdException") && memberIdLostOnFailover()) {
                // A request that the checks of the JoinGroup, SyncGroup and Heartbeat responses
                // do not see, e.g. an OffsetCommit, is fenced first.
                violation("static-member-lost-on-failover", name + " (static " + instanceId + ") got member id " + shortId(joinMemberId) +
                    " from a JoinGroup before a failover; the loaded group maps the instance to " + shortId(coordinator.classicGroup(GROUP_ID)
                    .map(g -> g.staticMemberId(instanceId)).orElse("none")) + " and fences the consumer: " + error);
                stopAfter(error);
            } else if (error.contains("Unexpected error from SyncGroup: The coordinator is loading")) {
                violation("sync-during-load", name + " " + error);
            } else if (error.contains("Unexpected error from SyncGroup") && SYNC_PROTOCOL_ISSUES.stream().anyMatch(this::hasIssue)) {
                count("explained:client-error");
            } else if ((error.contains("UnknownServerException") || error.contains("The server experienced an unexpected error")) &&
                (hasIssue("upgrade-before-first-generation") || hasIssue("upgrade-member-without-group-protocol") ||
                    hasIssue("conversion-too-large") || hasIssue("upgrade-assigns-missing-partitions") ||
                    hasIssue("upgrade-fails-on-overlapping-assignment")) ||
                error.contains("InconsistentGroupProtocolException") && (hasIssue("join-rejected-after-load") || protocolCountsDrifted) ||
                error.contains("GroupIdNotFoundException") && hasIssue("heartbeat-after-downgrade")) {
                count("explained:client-error");
            } else if (error.startsWith("poll: UnknownMemberIdException") || error.startsWith("poll: StaleMemberEpochException")) {
                violation("member-error-thrown", name + " " + error);
            } else if (expectedApplicationError(error)) {
                count("explained:client-error:application");
                trace(name + " " + error);
            } else if (error.contains("Consumer is not subscribed to any topics or assigned any partitions") &&
                (hasIssue("unsubscribe-completed-by-fencing") || hasIssue("subscription-update-lost-while-leaving") ||
                    hasIssue("subscription-cleared-by-earlier-leave"))) {
                // The outdated revocation of the leave cleared the subscription of the consumer.
                count("explained:client-error");
            } else if (error.contains("Failed to apply the new assignment") && (hasIssue("stale-member-rejoins-after-unsubscribe") ||
                hasIssue("subscription-update-kept-after-unsubscribe"))) {
                count("explained:client-error");
            } else if (error.contains("GroupIdNotFoundException") && hasIssue("late-leave-group-id-not-found-fatal")) {
                count("explained:client-error");
            } else {
                violation("client-error", name + " " + error);
            }
        }

        /**
         * @return True if the error is one that the behavior of the application causes: a
         *         wakeup, an interrupt, a callback that throws, a short API timeout. Some
         *         applications poll again at once after a wakeup, or subscribe again at once
         *         after an interrupted unsubscribe().
         */
        private boolean expectedApplicationError(String error) {
            if (error.startsWith("unsubscribe: ")) unsubscribeReturnedEarly = true;
            if (wakeups && error.contains(": WakeupException")) {
                if (error.startsWith("poll")) pollAgainNow = applicationRng.nextBoolean();
                return true;
            }
            if (interrupts && error.contains(": InterruptException")) {
                if (!scripted && error.startsWith("unsubscribe") && unsubscribedFrom != null && applicationRng.nextBoolean() && !subscribed() &&
                    !stopping) {
                    ClientSubscription previous = unsubscribedFrom;
                    actions.addFirst(() -> subscribe(previous));
                }
                return true;
            }
            if (throwingCallbacks && error.contains("User rebalance callback throws an error")) return true;
            if (apiTimeoutMs > 0 && error.contains(": TimeoutException")) return true;
            // assign() fails while an unsubscribe() that returned early has not cleared the
            // subscription yet: the application waits for its next subscription.
            if (error.startsWith("assign: IllegalStateException") && unsubscribeReturnedEarly) {
                manual = Set.of();
                return true;
            }
            // subscribe() to topics fails while the consumer still subscribes to a pattern, or the
            // reverse, when the unsubscribe() that came before returned early: the application
            // unsubscribes again, then subscribes.
            if (error.startsWith("subscribe: IllegalStateException") && error.contains("mutually exclusive") && unsubscribeReturnedEarly) {
                ClientSubscription intended = clientSubscription();
                actions.addFirst(() -> subscribe(intended));
                actions.addFirst(this::unsubscribe);
                return true;
            }
            return false;
        }

        /**
         * @return True if the member id of the last JoinGroup response of this static classic
         *         consumer was lost with a coordinator that moved: the loaded classic group has
         *         another member id for the instance.
         */
        private boolean memberIdLostOnFailover() {
            if (async != null || joinMemberId.isEmpty() || coordinator.incarnation() == joinIncarnation) return false;
            return coordinator.classicGroup(GROUP_ID).map(g -> !joinMemberId.equals(g.staticMemberId(instanceId))).orElse(false);
        }

        /**
         * The application stops on an error that it cannot recover from: a classic consumer
         * crashes, the consumer of the consumer protocol has already failed.
         */
        private void stopAfter(String error) {
            trace(name + " stops after: " + error);
            if (async == null && !consumer.isClosed()) {
                stopping = true;
                stoppedAtMs = now();
                consumer.crash();
            }
        }

        /**
         * @return True if another instance with the same group.instance.id ran at the same time as
         *         this one, or if a delayed JoinGroup of a stopped one replaced its member.
         */
        private boolean otherInstanceOverlapped() {
            if (instanceRunningAtStart || replacedByStoppedInstance) return true;
            int index = drivers.indexOf(this);
            for (int i = 0; i < drivers.size(); i++) {
                Driver d = drivers.get(i);
                if (d != this && instanceId.equals(d.instanceId) && (!d.consumer.isClosed() || i > index)) return true;
            }
            return false;
        }

        /**
         * A response arrived: the network thread of the async consumer handles it. In the
         * classic consumer, an application thread blocked in the network client returns with
         * it, and the heartbeat thread polls on its own schedule.
         */
        void onResponse() {
            if (async != null) {
                scheduleNetworkRun(0);
            } else if (consumer.waiting()) {
                consumer.responseArrived();
                if (!consumer.waiting()) scheduleAppStep(0);
            }
        }

        private boolean hasIssue(String kind) {
            return issuesByConsumer.getOrDefault(name, Set.of()).contains(kind);
        }

        // Hooks.

        @Override
        public MetadataResponse metadataResponse(SimGroupConsumer c, MetadataRequest.Builder request) {
            boolean byIds = !request.isAllTopics() && request.topicIds().stream().anyMatch(id -> !Uuid.ZERO_UUID.equals(id));
            count("metadata:" + (request.isAllTopics() ? "all" : byIds ? "ids" : "names"));
            MetadataResponse response = cluster.metadataResponse(request);
            if (byIds) {
                trace(name + " metadata for topic ids " + request.topicIds().stream().map(id -> topicName(id) + "/" +
                    HeartbeatSimCluster.shortId(id)).sorted().toList() + " -> " + response.topicMetadata().stream()
                    .map(t -> t.topic() + "=" + t.error()).sorted().toList());
            }
            return response;
        }

        @Override
        public void onMetadataUpdateStalled(SimGroupConsumer c, MetadataRequest.Builder request, MetadataResponse response, RuntimeException error) {
            Set<String> unknown = new TreeSet<>();
            response.data().topics().forEach(topic -> {
                if (topic.name() == null) unknown.add(topicName(topic.topicId()) + " (" + HeartbeatSimCluster.shortId(topic.topicId()) + ")");
            });
            violation("metadata-stall-unknown-topic-id", name + " requested the metadata of topic ids " +
                request.topicIds().stream().map(HeartbeatSimCluster::shortId).sorted().toList() + "; the brokers answer UNKNOWN_TOPIC_ID " +
                "without a name for " + unknown + ", NetworkClient fails in handleSuccessfulResponse (" + error.getMessage() +
                ") and the client sends no other metadata request; client " + consumer);
        }

        @Override
        public void wakeupNetworkThread(SimGroupConsumer c) {
            if (async != null && networkThreadLatencyMs > 0) {
                scheduleNetworkRun(applicationRng.nextInt(networkThreadLatencyMs + 1));
                return;
            }
            scheduleNetworkRun(async == null ? 0 : rng.nextInt(2));
        }

        @Override
        public boolean callbackThrows(SimGroupConsumer c, String method) {
            boolean fails = scripted ? throwingCallbackMethods.remove(method) : throwingCallbacks && chaos && applicationRng.nextDouble() < 0.3;
            if (fails) {
                count("workload:callback-throws");
                trace(name + " " + method + " throws");
            }
            return fails;
        }

        @Override
        public void onClientIssue(SimGroupConsumer c, String kind, String detail) {
            violation(kind, detail);
        }

        @Override
        public void onCallback(SimGroupConsumer c, String method, Set<TopicPartition> partitions) {
            trace(name + " " + method + " " + new TreeSet<>(partitions.stream().map(TopicPartition::toString).toList()));
            callbacks.add(method + " " + new TreeSet<>(partitions.stream().map(TopicPartition::toString).toList()));
            boolean threw = method.endsWith(" threw");
            if (threw) {
                // The callback that released the partitions failed: the membership manager may
                // invoke it again for them.
                callbackOwned.removeAll(partitions);
                releasedByFailedCallback.addAll(partitions);
                if (commitsAfterRevocation) {
                    releasedButTracked.addAll(partitions);
                } else {
                    partitions.forEach(processed::remove);
                }
                return;
            }
            if (method.equals("onPartitionsAssigned")) releasedByFailedCallback.removeAll(partitions);
            if (!method.equals("onPartitionsAssigned")) {
                if (commitsAfterRevocation) {
                    releasedButTracked.addAll(partitions);
                } else {
                    partitions.forEach(processed::remove);
                }
            }
            for (TopicPartition tp : partitions) {
                if (method.equals("onPartitionsAssigned")) {
                    if (!callbackOwned.add(tp)) {
                        violation("callback-assigned-twice", name + " " + tp + " passed to onPartitionsAssigned while owned");
                    }
                } else if (!callbackOwned.remove(tp)) {
                    if (releasedByFailedCallback.remove(tp)) {
                        count("explained:callback-released-unowned:retry-of-failed-callback");
                    } else {
                        violation("callback-released-unowned", name + " " + tp + " passed to " + method + " while not owned");
                    }
                } else {
                    releasedByFailedCallback.remove(tp);
                }
            }
        }

        @Override
        public long callbackDurationMs(SimGroupConsumer c, String method) {
            if (scripted) return scriptedCallbackDurationMs;
            if (chaos && rng.nextDouble() < params.slowCallback) {
                return rng.nextInt(classicConfig.maxPollIntervalMs());
            }
            return 0;
        }

        @Override
        public int recordsPerPoll(SimGroupConsumer c, TopicPartition partition) {
            return scripted ? 1 : rng.nextInt(5);
        }

        @Override
        public void onRecords(SimGroupConsumer c, Map<TopicPartition, Long> positions) {
            processed.putAll(positions);
            commitDue = true;
        }

        @Override
        public void onCommitCompleted(SimGroupConsumer c, String call, Map<TopicPartition, OffsetAndMetadata> offsets, Throwable error) {
            String result = error == null ? "NONE" : error.getClass().getSimpleName();
            count("app-" + call + ":" + result);
            if (error != null) trace(name + " " + call + " failed: " + result);
        }

        @Override
        public void onStaleAssignmentApplied(SimGroupConsumer c, Set<TopicPartition> assigned, Set<TopicPartition> added, String reason) {
            if (added.isEmpty() && c.assignedPartitions().containsAll(assigned)) return;
            violation("stale-assignment-applied", name + " applies " + new TreeSet<>(assigned.stream().map(TopicPartition::toString).toList()) +
                " (added " + new TreeSet<>(added.stream().map(TopicPartition::toString).toList()) + ") of an aborted reconciliation: " + reason);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Network.
    // ---------------------------------------------------------------------------------------------

    /**
     * A request that the coordinator handles: its label, and whether the client gave up on it,
     * as of when its operation runs.
     */
    private record RequestToken(String label, InFlight inFlight) { }

    private void restoreRequest(RequestToken token) {
        currentToken = token;
        currentRequest = token == null ? "" : token.label();
        currentRequestAbandoned = token != null && (token.inFlight().abandoned || token.inFlight().connection.closed);
    }

    private static final class InFlight {
        final ClientRequest request;
        // The members that a JoinGroup added to a consumer group.
        Set<String> joinedMembers = Set.of();
        // The member id that the successful response of a JoinGroup gave the consumer.
        String joinResponseMemberId;
        final Connection connection;
        boolean responded;
        boolean abandoned;
        boolean loseResponse;
        // The consumer assigned its partitions manually when it sent the request.
        boolean manualAtSend;

        InFlight(ClientRequest request, Connection connection) {
            this.request = request;
            this.connection = connection;
        }
    }

    /**
     * A connection from a client to a broker. The requests arrive in order, and the broker reads
     * the next request only once it sent the response to the previous one.
     */
    private final class Connection {
        final Driver driver;
        final String destination;
        final Deque<InFlight> arrived = new ArrayDeque<>();
        boolean busy;
        boolean closed;
        long lastArrivalMs;
        long lastResponseMs;

        Connection(Driver driver, String destination) {
            this.driver = driver;
            this.destination = destination;
        }

        void send(InFlight f) {
            if (f.request.apiKey() == ApiKeys.CONSUMER_GROUP_HEARTBEAT) driver.heartbeatsSent++;
            if (time.milliseconds() >= driver.partitionedFromMs && time.milliseconds() < driver.partitionedToMs) {
                trace(driver.name + " " + f.request.apiKey() + " is lost in the network partition");
                return;
            }
            long delayMs = networkDelayMs();
            for (Iterator<RequestRule> it = requestRules.iterator(); it.hasNext(); ) {
                RequestRule rule = it.next();
                if (rule.consumer().equals(driver.name) && rule.apiKey() == f.request.apiKey() &&
                    rule.matches().test(f.request.requestBuilder().build(driver.version(f.request)))) {
                    it.remove();
                    if (rule.loseResponse()) {
                        trace(driver.name + " " + f.request.apiKey() + " will lose its response");
                        f.loseResponse = true;
                        break;
                    }
                    if (rule.delayMs() < 0) {
                        trace(driver.name + " " + f.request.apiKey() + " is lost");
                        return;
                    }
                    trace(driver.name + " " + f.request.apiKey() + " is delayed by " + rule.delayMs() + " ms");
                    delayMs = rule.delayMs();
                    // A delayed request does not hold back the next ones of the connection.
                    schedule(delayMs, driver.name + " request arrives", () -> {
                        arrived.add(f);
                        maybeProcess();
                    });
                    return;
                }
            }
            long arrival = Math.max(lastArrivalMs, time.milliseconds() + delayMs);
            lastArrivalMs = arrival;
            schedule(arrival - time.milliseconds(), driver.name + " request arrives", () -> {
                if (closed && rng.nextBoolean()) {
                    trace(driver.name + " " + f.request.apiKey() + " lost with its connection");
                    return;
                }
                arrived.add(f);
                maybeProcess();
            });
        }

        void maybeProcess() {
            if (busy || arrived.isEmpty()) return;
            busy = true;
            InFlight f = arrived.poll();
            RequestToken previous = currentToken;
            handle(driver, f, response -> {
                busy = false;
                long delivery = Math.max(lastResponseMs, time.milliseconds() + networkDelayMs());
                lastResponseMs = delivery;
                schedule(delivery - time.milliseconds(), driver.name + " response arrives", () -> deliver(f, response));
                maybeProcess();
            });
            restoreRequest(previous);
        }

        /**
         * Checks that a consumer that left the group and rejoins does not get the response of a
         * heartbeat that it sent before it left: the client applies its epoch and its assignment.
         */
        void checkHeartbeatResponseAfterLeave(InFlight f, AbstractResponse response) {
            if (!(response instanceof ConsumerGroupHeartbeatResponse heartbeat) || driver.async == null ||
                heartbeat.data().errorCode() != Errors.NONE.code() || heartbeat.data().memberEpoch() <= 0 ||
                driver.async.state() != MemberState.JOINING) {
                return;
            }
            int requestEpoch = ((ConsumerGroupHeartbeatRequest) f.request.requestBuilder().build(version(f.request))).data().memberEpoch();
            if (requestEpoch <= 0) return;
            List<String> assignment = heartbeat.data().assignment() == null ? null : heartbeat.data().assignment().topicPartitions().stream()
                .flatMap(tp -> tp.partitions().stream().map(p -> topicName(tp.topicId()) + "-" + p)).sorted().toList();
            driver.staleResponseEpoch = heartbeat.data().memberEpoch();
            violation("heartbeat-response-applied-after-leave", driver.name + " rejoins the group (JOINING) and gets the response of " +
                "its heartbeat at epoch " + requestEpoch + ", sent before it left: it takes epoch " + heartbeat.data().memberEpoch() +
                (assignment == null ? "" : " and the assignment " + assignment) + " that the coordinator gave the member before it left");
        }

        /**
         * Checks that the response to a leave heartbeat that unsubscribe() did not wait for does
         * not make the consumer fail once it joins again: the heartbeat manager ignores
         * GROUP_ID_NOT_FOUND only when the member is UNSUBSCRIBED.
         */
        void checkLeaveResponseAfterRejoin(InFlight f, AbstractResponse response) {
            if (!(response instanceof ConsumerGroupHeartbeatResponse heartbeat) || driver.async == null ||
                heartbeat.data().errorCode() != Errors.GROUP_ID_NOT_FOUND.code() || driver.async.state() == MemberState.UNSUBSCRIBED) {
                return;
            }
            int requestEpoch = ((ConsumerGroupHeartbeatRequest) f.request.requestBuilder().build(version(f.request))).data().memberEpoch();
            if (requestEpoch >= 0) return;
            violation("late-leave-group-id-not-found-fatal", driver.name + " gets GROUP_ID_NOT_FOUND for its leave heartbeat at epoch " +
                requestEpoch + " while it is " + driver.async.state() + ": the heartbeat manager fails the member, which subscribed again " +
                "after an unsubscribe() that returned before the response");
        }

        void deliver(InFlight f, AbstractResponse response) {
            SimGroupConsumer consumer = driver.consumer;
            if (consumer.isClosed() || closed || f.abandoned) return;
            if (f.loseResponse) {
                trace(driver.name + " " + f.request.apiKey() + " response is lost");
                return;
            }
            boolean inFlight = false;
            for (ClientRequest request : consumer.client().requests()) {
                if (request == f.request) {
                    inFlight = true;
                    break;
                }
            }
            if (!inFlight) return;
            f.responded = true;
            checkHeartbeatResponseAfterLeave(f, response);
            checkLeaveResponseAfterRejoin(f, response);
            if (response instanceof ConsumerGroupHeartbeatResponse heartbeat && heartbeat.data().errorCode() == Errors.NONE.code() &&
                heartbeat.data().assignment() != null) {
                Map<Uuid, Set<Integer>> assignment = new HashMap<>();
                heartbeat.data().assignment().topicPartitions().forEach(tp -> assignment.put(tp.topicId(), Set.copyOf(tp.partitions())));
                driver.target = assignment;
            }
            consumer.client().respondToRequest(f.request, response);
            driver.onResponse();
        }
    }

    private static short version(ClientRequest request) {
        AbstractRequest.Builder<?> builder = request.requestBuilder();
        return NodeApiVersions.create().latestUsableVersion(request.apiKey(), builder.oldestAllowedVersion(),
            builder.latestAllowedVersion());
    }

    /**
     * @return The request as the broker parses it from the bytes of its version.
     */
    private static AbstractRequest roundTrip(AbstractRequest request) {
        return AbstractRequest.parseRequest(request.apiKey(), request.version(), request.serialize()).request;
    }

    /**
     * @return The response as the client parses it from the bytes of the version of its request.
     */
    private static AbstractResponse roundTrip(ApiKeys apiKey, AbstractResponse response, short version) {
        return AbstractResponse.parseResponse(apiKey, MessageUtil.toByteBufferAccessor(response.data(), version), version);
    }

    private static int brokerId(String destination) {
        return Integer.parseInt(destination.startsWith("+") ? destination.substring(1) : destination);
    }

    private void handle(Driver driver, InFlight f, Consumer<AbstractResponse> respond) {
        ClientRequest request = f.request;
        short version = driver.version(request);
        AbstractRequest body = request.requestBuilder().build(version);
        // The broker reads the classic requests at their version: the fields that the version
        // does not have take their default values.
        if (driver.async == null && HeartbeatSimClassicClients.GROUP_REQUESTS.contains(request.apiKey())) body = roundTrip(body);
        int nodeId = brokerId(request.destination());
        String clientId = driver.name;
        restoreRequest(new RequestToken(driver.name + " " + request.apiKey() +
            (body instanceof ConsumerGroupHeartbeatRequest hb ? " epoch " + hb.data().memberEpoch() : ""), f));
        switch (request.apiKey()) {
            case FIND_COORDINATOR: {
                FindCoordinatorRequest find = (FindCoordinatorRequest) body;
                String key = find.data().coordinatorKeys().isEmpty() ? find.data().key() : find.data().coordinatorKeys().get(0);
                Optional<Integer> coordinatorNode = coordinator.findCoordinator(nodeId);
                if (coordinatorNode.isEmpty()) {
                    respond.accept(FindCoordinatorResponse.prepareResponse(Errors.COORDINATOR_NOT_AVAILABLE, key, Node.noNode()));
                } else {
                    int node = coordinatorNode.get();
                    respond.accept(FindCoordinatorResponse.prepareResponse(Errors.NONE, key, new Node(node, "localhost", 9092 + node)));
                }
                break;
            }
            case CONSUMER_GROUP_HEARTBEAT:
                handleConsumerGroupHeartbeat(driver, (ConsumerGroupHeartbeatRequest) body, version, nodeId, clientId, respond);
                break;
            case OFFSET_COMMIT: {
                OffsetCommitRequestData data = ((OffsetCommitRequest) body).data().duplicate();
                coordinator.commitOffsets(nodeId, version, clientId, data, (req, response) -> {
                    traceCommit(driver, req, response);
                    if (driver.async == null && response.topics().stream().flatMap(topic -> topic.partitions().stream())
                        .anyMatch(partition -> partition.errorCode() == Errors.FENCED_INSTANCE_ID.code())) {
                        checkFencedStaticMember(driver, "OffsetCommit", req.memberId(), Errors.FENCED_INSTANCE_ID);
                    }
                    OffsetCommitResponse commitResponse = new OffsetCommitResponse(response);
                    respond.accept(driver.async == null ? roundTrip(ApiKeys.OFFSET_COMMIT, commitResponse, version) : commitResponse);
                });
                break;
            }
            case OFFSET_FETCH: {
                OffsetFetchRequest fetch = (OffsetFetchRequest) body;
                OffsetFetchRequestData.OffsetFetchRequestGroup group = fetch.data().groups().get(0).duplicate();
                coordinator.fetchOffsets(nodeId, version, group, fetch.data().requireStable(), response -> {
                    count("offset-fetch:" + Errors.forCode(response.errorCode()));
                    checkFetchedOffsets(driver, response);
                    respond.accept(new OffsetFetchResponse(new OffsetFetchResponseData().setGroups(List.of(response)), version));
                });
                break;
            }
            case FETCH: {
                FetchRequestData data = ((FetchRequest) body).data();
                FetchResponseData response = new FetchResponseData().setErrorCode(Errors.NONE.code()).setSessionId(0);
                boolean errors = false;
                // The fetches of a consumer with a fetch buffer return records.
                boolean withRecords = driver.async != null && driver.fetchBuffer;
                boolean records = false;
                for (FetchRequestData.FetchTopic topic : data.topics()) {
                    FetchResponseData.FetchableTopicResponse topicResponse = new FetchResponseData.FetchableTopicResponse()
                        .setTopicId(topic.topicId())
                        .setTopic(topic.topic());
                    Uuid topicId = topic.topicId() != null && !topic.topicId().equals(Uuid.ZERO_UUID) ? topic.topicId() :
                        cluster.topicId(topic.topic()).orElse(Uuid.ZERO_UUID);
                    for (FetchRequestData.FetchPartition partition : topic.partitions()) {
                        Errors error = partitionError(nodeId, topicId, partition.partition(), partition.currentLeaderEpoch());
                        if (error != Errors.NONE) {
                            errors = true;
                            count("fetch:" + error);
                            topicResponse.partitions().add(FetchResponse.partitionResponse(partition.partition(), error));
                            continue;
                        }
                        MemoryRecords batch = MemoryRecords.EMPTY;
                        int count = !withRecords ? 0 : scripted ? 5 : applicationRng.nextInt(5);
                        if (count > 0) {
                            SimpleRecord[] simpleRecords = new SimpleRecord[count];
                            for (int i = 0; i < count; i++) simpleRecords[i] = new SimpleRecord(time.milliseconds(), null, new byte[] {(byte) i});
                            batch = MemoryRecords.withRecords(partition.fetchOffset(), Compression.NONE, simpleRecords);
                            records = true;
                        }
                        topicResponse.partitions().add(new FetchResponseData.PartitionData()
                            .setPartitionIndex(partition.partition())
                            .setHighWatermark(1_000_000)
                            .setLastStableOffset(1_000_000)
                            .setLogStartOffset(0)
                            .setRecords(batch));
                    }
                    response.responses().add(topicResponse);
                }
                // The broker answers at once when a partition has an error or records.
                long waitMs = errors || records ? 0 : Math.min(data.maxWaitMs(), 100 + rng.nextInt(400));
                schedule(waitMs, "fetch wait", () -> respond.accept(FetchResponse.of(response)));
                break;
            }
            case LIST_OFFSETS: {
                ListOffsetsRequestData data = ((ListOffsetsRequest) body).data();
                ListOffsetsResponseData response = new ListOffsetsResponseData();
                for (ListOffsetsRequestData.ListOffsetsTopic topic : data.topics()) {
                    ListOffsetsResponseData.ListOffsetsTopicResponse topicResponse = new ListOffsetsResponseData.ListOffsetsTopicResponse()
                        .setName(topic.name());
                    Uuid topicId = cluster.topicId(topic.name()).orElse(Uuid.ZERO_UUID);
                    for (ListOffsetsRequestData.ListOffsetsPartition partition : topic.partitions()) {
                        Errors error = partitionError(nodeId, topicId, partition.partitionIndex(), partition.currentLeaderEpoch());
                        if (error == Errors.UNKNOWN_TOPIC_ID) error = Errors.UNKNOWN_TOPIC_OR_PARTITION;
                        if (error != Errors.NONE) count("list-offsets:" + error);
                        topicResponse.partitions().add(new ListOffsetsResponseData.ListOffsetsPartitionResponse()
                            .setPartitionIndex(partition.partitionIndex())
                            .setErrorCode(error.code())
                            .setOffset(error == Errors.NONE ? 0 : -1)
                            .setTimestamp(-1)
                            .setLeaderEpoch(-1));
                    }
                    response.topics().add(topicResponse);
                }
                respond.accept(new ListOffsetsResponse(response));
                break;
            }
            default:
                if (CLASSIC_APIS.contains(request.apiKey())) {
                    handleClassic(driver, request.apiKey(), body, version, nodeId, clientId,
                        response -> respond.accept(roundTrip(request.apiKey(), response, version)));
                } else {
                    violation("unexpected-request", driver.name + " sent " + request.apiKey());
                }
        }
    }

    /** The states of a consumer that is a member of its group or joins it. */
    private static final Set<MemberState> ACTIVE_MEMBER_STATES = Set.of(
        MemberState.JOINING, MemberState.RECONCILING, MemberState.ACKNOWLEDGING, MemberState.STABLE);

    /**
     * The error of a partition in a fetch or a list offsets request to the broker:
     * KafkaApis#handleFetchRequest and the checks of ReplicaManager on the leader and its epoch.
     */
    private Errors partitionError(int nodeId, Uuid topicId, int partition, int currentLeaderEpoch) {
        if (cluster.topicName(topicId).isEmpty()) return Errors.UNKNOWN_TOPIC_ID;
        Optional<int[]> leaderAndEpoch = cluster.leaderAndEpoch(topicId, partition);
        if (leaderAndEpoch.isEmpty()) return Errors.UNKNOWN_TOPIC_OR_PARTITION;
        if (leaderAndEpoch.get()[0] != nodeId) return Errors.NOT_LEADER_OR_FOLLOWER;
        if (currentLeaderEpoch >= 0 && currentLeaderEpoch < leaderAndEpoch.get()[1]) return Errors.FENCED_LEADER_EPOCH;
        if (currentLeaderEpoch > leaderAndEpoch.get()[1]) return Errors.UNKNOWN_LEADER_EPOCH;
        return Errors.NONE;
    }

    /**
     * A ConsumerGroupHeartbeat request, as KafkaApis hands it to the group coordinator.
     */
    private void handleConsumerGroupHeartbeat(
        Driver driver,
        ConsumerGroupHeartbeatRequest request,
        short version,
        int nodeId,
        String clientId,
        Consumer<AbstractResponse> respond
    ) {
        ConsumerGroupHeartbeatRequestData data = request.data().duplicate();
        // What the coordinator knows when its operation runs: the reason why it refuses to convert
        // the classic group for a member that joins, and whether the group is full for the member,
        // which gets GROUP_MAX_SIZE_REACHED whatever its epoch.
        List<Optional<String>> refusal = new ArrayList<>(List.of(Optional.empty()));
        boolean[] full = new boolean[1];
        Runnable beforeOperation = () -> {
            if (data.memberEpoch() == 0) refusal.set(0, upgradeRefusal());
            full[0] = consumerGroupFull() && member(data.memberId()) == null;
        };
        coordinator.consumerGroupHeartbeat(nodeId, version, clientId, data, beforeOperation, response -> {
            if (response.errorCode() == Errors.GROUP_MAX_SIZE_REACHED.code()) {
                checkGroupFull(driver, full[0]);
            }
            if (data.memberEpoch() == 0 && response.errorCode() == Errors.GROUP_ID_NOT_FOUND.code()) {
                checkRefusedUpgrade(driver, refusal.get(0));
            }
            traceHeartbeat(driver, data, response);
            respond.accept(new ConsumerGroupHeartbeatResponse(response));
        });
    }

    private static final Set<ApiKeys> CLASSIC_APIS = Set.of(ApiKeys.JOIN_GROUP, ApiKeys.SYNC_GROUP, ApiKeys.HEARTBEAT, ApiKeys.LEAVE_GROUP);

    /**
     * What the coordinator knows about the group when the operation of a JoinGroup runs.
     */
    private static final class JoinState {
        boolean removedMember;
        String groupType = "none";
        Map<String, Set<String>> knownProtocols = Map.of();
        boolean abandonedStaticJoin;
        boolean toNonEmptyConsumerGroup;
        boolean full;
        Optional<String> staticMember = Optional.empty();
        Optional<Set<String>> ignoredSubscription = Optional.empty();
        int generationBefore = -1;
        // The coordinator that processes the JoinGroup.
        int incarnation = -1;
        String memberBefore = "";
        Set<String> consumerGroupMembersBefore = Set.of();
        Set<String> classicGroupMembersBefore = Set.of();
        // The client gave up on the request, and the member of the consumer group before it.
        boolean abandoned;
        ConsumerGroupMember consumerMemberBefore;
        // The leader and the generation of the stable classic group that the JoinGroup converted
        // the consumer group to, if it did.
        String downgradeLeader;
        int downgradeGeneration = -1;
    }

    /**
     * KafkaApis#handleJoinGroupRequest: the JoinGroup of a classic consumer.
     */
    private void handleJoinGroup(
        Driver driver,
        JoinGroupRequestData data,
        short version,
        int nodeId,
        String clientId,
        Consumer<AbstractResponse> respond
    ) {
        // What the coordinator knows when its operation runs.
        JoinState state = new JoinState();
        Runnable beforeOperation = () -> {
            // A member that the consumer group removed rejoins with its member id and the
            // partitions it still owns, or as a new member when an error that the heartbeat
            // thread got during the rebalance callback reset its member id.
            state.removedMember = !ownedPartitions(data).isEmpty() &&
                coordinator.consumerGroup(GROUP_ID).map(g -> !g.members().containsKey(data.memberId())).orElse(false);
            state.groupType = groupType();
            if (driver.franzGoLike) listRangeFirst(driver, data, state.groupType);
            state.knownProtocols = classicMemberProtocols();
            // The consumer got a member id since it sent this request without one, or it gave
            // up on the request.
            state.abandonedStaticJoin = data.groupInstanceId() != null && data.memberId().isEmpty() &&
                (!driver.consumer.memberId().isEmpty() || currentRequestAbandoned);
            // A JoinGroup without member id replaces the static member of the instance when
            // the coordinator processes it: the member of a later JoinGroup of the consumer is
            // fenced before this response arrives.
            if (state.abandonedStaticJoin && staticMemberId(data.groupInstanceId()).isPresent()) {
                driver.replacedByOwnJoin = true;
                trace(driver.name + " JoinGroup that it gave up on replaces the static member " +
                    shortId(staticMemberId(data.groupInstanceId()).get()));
            }
            if (driver.consumer.isClosed() && data.groupInstanceId() != null && data.memberId().isEmpty()) {
                markReplacedByStoppedInstance(driver, data.groupInstanceId());
            }
            state.classicGroupMembersBefore = classicGroupMemberIds();
            state.toNonEmptyConsumerGroup = coordinator.consumerGroup(GROUP_ID).map(g -> !g.members().isEmpty()).orElse(false);
            state.full = groupFull();
            // The static member of the instance in a classic group, which the JoinGroup replaces.
            state.staticMember = data.groupInstanceId() == null || coordinator.consumerGroup(GROUP_ID).isPresent() ?
                Optional.empty() : staticMemberId(data.groupInstanceId());
            state.ignoredSubscription = data.memberId().isEmpty() ?
                state.staticMember.flatMap(memberId -> changedStaticSubscription(memberId, data)) : Optional.empty();
            state.generationBefore = coordinator.classicGroup(GROUP_ID).map(ClassicGroup::generationId).orElse(-1);
            state.incarnation = coordinator.incarnation();
            state.memberBefore = describeConsumerGroupMember(data.memberId());
            state.consumerGroupMembersBefore = consumerGroupMemberIds();
            state.abandoned = currentRequestAbandoned;
            state.consumerMemberBefore = coordinator.consumerGroup(GROUP_ID).map(g -> g.members().get(data.memberId())).orElse(null);
        };
        InFlight inFlight = currentToken.inFlight();
        // The members that the JoinGroup adds to a consumer group, with a member id that the
        // coordinator gives them before v4.
        Runnable afterOperation = () -> {
            Set<String> added = new TreeSet<>(consumerGroupMemberIds());
            added.removeAll(state.consumerGroupMembersBefore);
            inFlight.joinedMembers = added;
            // The members that the JoinGroup creates, but not those that a conversion of the
            // group carries over.
            Set<String> created = new TreeSet<>(added);
            created.addAll(classicGroupMemberIds());
            created.removeAll(state.classicGroupMembersBefore);
            created.removeAll(state.consumerGroupMembersBefore);
            driver.memberIdsCreated.addAll(created);
            if (state.abandoned) checkReleasedByStaleJoin(driver, data, state.consumerMemberBefore);
            if (state.toNonEmptyConsumerGroup && coordinator.consumerGroup(GROUP_ID).isEmpty()) {
                coordinator.classicGroup(GROUP_ID).filter(g -> g.isInState(ClassicGroupState.STABLE)).ifPresent(g -> {
                    state.downgradeLeader = g.leaderOrNull();
                    state.downgradeGeneration = g.generationId();
                });
            }
        };
        coordinator.joinGroup(nodeId, version, clientId, data, beforeOperation, afterOperation, response -> {
            // GroupMetadataManager#classicGroupJoin takes a JoinGroup to a non-empty consumer group
            // to the consumer group, and any other to a classic group, which it creates or
            // converts from the empty consumer group.
            String groupType = state.groupType.equals("none") || state.groupType.equals("consumer") && !state.toNonEmptyConsumerGroup ?
                "classic" : state.groupType;
            if (!response.memberId().isEmpty()) driver.memberIdsGiven.add(response.memberId());
            if (response.errorCode() == Errors.GROUP_MAX_SIZE_REACHED.code() && state.staticMember.isPresent()) {
                violation("static-rejoin-rejected-full-group", driver.name + " JoinGroup of " + data.groupInstanceId() +
                    " with member id '" + shortId(data.memberId()) + "' gets GROUP_MAX_SIZE_REACHED although it replaces " +
                    "the static member " + shortId(state.staticMember.get()) + " of the full classic group");
            }
            checkRejectedClassicJoin(driver, data, response, state.toNonEmptyConsumerGroup, state.full);
            if (state.ignoredSubscription.isPresent() && response.errorCode() == Errors.NONE.code() &&
                response.generationId() == state.generationBefore) {
                ignoredTopics.addAll(state.ignoredSubscription.get());
                staticRejoinIgnoredGeneration = state.generationBefore;
                violation("static-rejoin-ignores-subscription", driver.name + " rejoins as " + data.groupInstanceId() +
                    " with a subscription that adds or removes " + state.ignoredSubscription.get() + " from the replaced " +
                    "member's: the stable classic group keeps generation " + state.generationBefore + " and its assignment");
            }
            checkFencedStaticMember(driver, "JoinGroup", data.memberId(), Errors.forCode(response.errorCode()));
            // The consumer gave up on the request once the coordinator processed it.
            boolean abandoned = state.abandonedStaticJoin ||
                data.groupInstanceId() != null && data.memberId().isEmpty() && inFlight.abandoned;
            if (abandoned && response.errorCode() == Errors.NONE.code() &&
                !response.memberId().equals(driver.consumer.memberId())) {
                driver.replacedByOwnJoin = true;
                trace(driver.name + " JoinGroup that it gave up on replaces its member " + shortId(driver.consumer.memberId()) +
                    " with " + shortId(response.memberId()));
            }
            if (response.errorCode() == Errors.INCONSISTENT_GROUP_PROTOCOL.code() && driver.expectedFailure == null) {
                checkRejectedJoin(driver, data, state.knownProtocols);
            }
            if (response.errorCode() == Errors.NONE.code() && response.skipAssignment() && groupType.equals("classic")) {
                // The topics of an ignored subscription are reported above.
                checkSkippedAssignment(driver, response, state.ignoredSubscription.orElse(Set.of()), true);
            } else if (response.errorCode() == Errors.NONE.code() && groupType.equals("classic") && data.groupInstanceId() != null &&
                !response.leader().equals(response.memberId()) &&
                coordinator.classicGroup(GROUP_ID).map(g -> g.isLeader(response.memberId())).orElse(false)) {
                unawareLeaderMemberId = response.memberId();
                unawareLeaderGeneration = response.generationId();
                checkSkippedAssignment(driver, response, state.ignoredSubscription.orElse(Set.of()), false);
            }
            if (state.removedMember && response.errorCode() == Errors.NONE.code()) {
                violation("removed-member-rejoins-with-partitions", driver.name + " rejoins the consumer group with " +
                    "member id " + shortId(data.memberId()) + " and owned " + ownedPartitions(data) + " after the group " +
                    "removed it; the coordinator creates a new member at generation " + response.generationId());
            }
            if (response.errorCode() == Errors.NONE.code() && state.downgradeLeader != null &&
                !response.leader().equals(state.downgradeLeader)) {
                // GroupMetadataManager#classicGroupJoinToConsumerGroup answers with no leader.
                downgradeLeaderMemberId = state.downgradeLeader;
                downgradeLeaderGeneration = state.downgradeGeneration;
            }
            traceJoin(driver, data, response);
            if (!state.memberBefore.isEmpty()) {
                trace(driver.name + " member " + state.memberBefore + " -> " + describeConsumerGroupMember(data.memberId()));
            }
            JoinGroupResponseData delivered = response;
            if (response.errorCode() == Errors.NONE.code()) {
                if (groupType.equals("consumer")) checkOwnedPartitionsOfEveryProtocol(driver, data, response);
                driver.joinProtocol = response.protocolName();
                driver.joinMemberId = response.memberId();
                inFlight.joinResponseMemberId = response.memberId();
                driver.joinIncarnation = state.incarnation;
                driver.joinGroupType = groupType;
                driver.leaderSubscriptions = new LinkedHashMap<>();
                driver.leaderGeneration = response.generationId();
                driver.toldLeader = response.leader().equals(response.memberId());
                if (groupType.equals("classic") && response.leader().equals(response.memberId())) {
                    // The subscriptions that the leader assigns from, in the order of the response.
                    for (JoinGroupResponseData.JoinGroupResponseMember member : response.members()) {
                        ConsumerProtocolSubscriptionView subscription = ConsumerProtocolSubscriptionView.of(member.metadata());
                        if (subscription != null) driver.leaderSubscriptions.put(member.memberId(), subscription.topics);
                    }
                }
                if (driver.franzGoLike && groupType.equals("classic") && "range".equals(response.protocolName())) {
                    driver.divergedFromFranzGo = true;
                }
                if (driver.franzGoLike && "range".equals(response.protocolName())) {
                    delivered = response.duplicate().setProtocolName("cooperative-sticky");
                }
                driver.leaderOwned = driver.leaderSubscriptions.isEmpty() ? Map.of() :
                    stickyOwnedPartitions(delivered.protocolName(), response.members());
                driver.leaderOwnedGenerations = driver.leaderSubscriptions.isEmpty() ? Map.of() :
                    stickyOwnedGenerations(delivered.protocolName(), response.members());
            }
            respond.accept(new JoinGroupResponse(delivered, version));
        });
    }

    /**
     * The requests of the classic protocol, as KafkaApis hands them to the group coordinator.
     */
    private void handleClassic(
        Driver driver,
        ApiKeys apiKey,
        AbstractRequest body,
        short version,
        int nodeId,
        String clientId,
        Consumer<AbstractResponse> respond
    ) {
        switch (apiKey) {
            case JOIN_GROUP:
                handleJoinGroup(driver, ((JoinGroupRequest) body).data().duplicate(), version, nodeId, clientId, respond);
                break;
            case SYNC_GROUP: {
                SyncGroupRequestData data = ((SyncGroupRequest) body).data().duplicate();
                if (driver.franzGoLike && data.protocolName() != null && driver.joinProtocol != null) {
                    data.setProtocolName(driver.joinProtocol);
                }
                String[] syncGroupType = {"none"};
                String[] classicState = {""};
                // What the coordinator knows when its operation runs.
                Runnable beforeOperation = () -> {
                    syncGroupType[0] = groupType();
                    classicState[0] = coordinator.classicGroup(GROUP_ID).map(g -> g.currentState().toString()).orElse("");
                    if (!data.assignments().isEmpty()) checkLeaderAssignment(driver, data);
                };
                coordinator.syncGroup(nodeId, version, clientId, data, beforeOperation, response -> {
                    traceSync(driver, data, response);
                    checkFencedStaticMember(driver, "SyncGroup", data.memberId(), Errors.forCode(response.errorCode()));
                    if (response.errorCode() == Errors.NONE.code() && response.assignment().length == 0 && syncGroupType[0].equals("classic")) {
                        // The leader did not assign the member: the coordinator fills in an empty
                        // assignment, which the Java consumer cannot read.
                        driver.leftOutByLeader = true;
                        count("expected:left-out-by-leader");
                        trace(driver.name + " gets an empty assignment: the leader left it out");
                    }
                    if (response.errorCode() == Errors.INCONSISTENT_GROUP_PROTOCOL.code()) {
                        checkSyncProtocol(driver, data, syncGroupType[0], classicState[0]);
                    }
                    SyncGroupResponseData delivered = response;
                    if (driver.franzGoLike && "range".equals(response.protocolName())) {
                        delivered = response.duplicate().setProtocolName("cooperative-sticky");
                    }
                    respond.accept(new SyncGroupResponse(delivered));
                });
                break;
            }
            case HEARTBEAT: {
                HeartbeatRequestData data = ((HeartbeatRequest) body).data().duplicate();
                coordinator.heartbeat(nodeId, version, clientId, data, response -> {
                    Errors error = Errors.forCode(response.errorCode());
                    checkFencedStaticMember(driver, "Heartbeat", data.memberId(), error);
                    count("classic-heartbeat:" + error);
                    if (error != Errors.NONE) {
                        trace(driver.name + " classic HB generation " + data.generationId() + " -> " + error);
                    }
                    respond.accept(new HeartbeatResponse(response));
                });
                break;
            }
            case LEAVE_GROUP: {
                LeaveGroupRequestData data = ((LeaveGroupRequest) body).normalizedData().duplicate();
                if (driver.leaveWithInstanceId && version >= 3) {
                    data.members().forEach(member -> member.setGroupInstanceId(driver.instanceId));
                }
                coordinator.leaveGroup(nodeId, version, clientId, data, response -> {
                    traceLeave(driver, data, response);
                    response.members().forEach(member ->
                        checkFencedStaticMember(driver, "LeaveGroup", member.memberId(), Errors.forCode(member.errorCode())));
                    respond.accept(new LeaveGroupResponse(response, version));
                });
                break;
            }
            default:
                throw new IllegalArgumentException("Not a request of the classic protocol: " + apiKey);
        }
    }

    /**
     * Checks the JoinGroup whose write timed out:
     * GroupMetadataManager#updateStaticMemberThenRebalanceOrCompleteJoin reverts the replacement
     * of a static member in a stable classic group when its write fails, even after a rebalance
     * gave the consumer the new member id in its JoinGroup response.
     */
    private void checkStaticJoinRevertedAfterResponse(String operation) {
        if (currentToken == null || currentToken.inFlight().request.apiKey() != ApiKeys.JOIN_GROUP) return;
        InFlight inFlight = currentToken.inFlight();
        Driver driver = inFlight.connection.driver;
        String given = inFlight.joinResponseMemberId;
        if (driver.instanceId == null || given == null || !given.equals(driver.joinMemberId)) return;
        String current = staticMemberId(driver.instanceId).orElse(null);
        if (given.equals(current)) return;
        driver.joinRevertedByTimeout = given;
        violation("static-join-reverted-after-response", driver.name + " (static " + driver.instanceId + ") got member id " +
            shortId(given) + " in a JoinGroup response before " + operation + " was written; the write times out and the " +
            "classic group maps the instance to " + (current == null ? "no member" : shortId(current)) + " again");
    }

    /**
     * Checks that the coordinator fences a static member only for another instance, or for a
     * JoinGroup of its own that it gave up on: a member id that the coordinator gave the consumer
     * before a failover must not be fenced by the member id of a stopped instance, whether the new
     * leader maps the instance to it or the old one reverts the replacement as it unloads.
     */
    private void checkFencedStaticMember(Driver driver, String request, String memberId, Errors error) {
        if (error != Errors.FENCED_INSTANCE_ID || driver.instanceId == null || driver.replacedByOwnJoin || driver.otherInstanceOverlapped()) {
            return;
        }
        // The coordinator reverted the replacement that gave the member id (static-join-reverted-after-response).
        if (!memberId.isEmpty() && memberId.equals(driver.joinRevertedByTimeout)) return;
        // The member id is the one of the last JoinGroup response, which another coordinator than
        // the active one gave, e.g. a deposed leader after the failover.
        if (memberId.isEmpty() || !memberId.equals(driver.joinMemberId) || coordinator.incarnation() == driver.joinIncarnation) return;
        // Without an active coordinator, the coordinator that unloads fenced the member.
        String current = staticMemberId(driver.instanceId).orElse(null);
        if (current != null && drivers.stream().anyMatch(d -> !d.consumer.isClosed() && current.equals(d.consumer.memberId()))) return;
        violation("static-member-lost-on-failover", driver.name + " " + request + " with member id " + shortId(memberId) +
            " that a JoinGroup gave it gets FENCED_INSTANCE_ID: " + (current == null ?
                "the coordinator that gave it the member id reverts the replacement of " + driver.instanceId + " as it unloads" :
                "after a failover, the group maps " + driver.instanceId + " to the member id " + shortId(current) + " of a stopped instance"));
    }

    /**
     * Checks that the leader of a classic group assigns each member partitions of the topics of
     * its subscription only, as the member's JoinGroup metadata for the selected protocol lists
     * them: a consumer rejects an assignment outside its subscription and rejoins. A case is
     * reported under the mechanism of the sticky assignors that produces it:
     * <ul>
     *   <li>classic-assignment-not-subscribed: AbstractStickyAssignor#allSubscriptionsEqual
     *       does not compare the empty subscriptions that come first in the order of the leader's
     *       map, so it takes the subscriptions as equal and runs the constrained assignment.</li>
     *   <li>assignment-outside-subscription: with subscriptions that are not equal, the general
     *       assignment of AbstractStickyAssignor (performReassignments) moves a partition back to
     *       its owner of an older generation without checking its subscription.</li>
     * </ul>
     * Any other case is reported as assignment-outside-subscription-unclassified.
     */
    private void checkLeaderAssignment(Driver leader, SyncGroupRequestData request) {
        Optional<ClassicGroup> groupOpt = coordinator.classicGroup(GROUP_ID);
        if (groupOpt.isEmpty() || coordinator.consumerGroup(GROUP_ID).isPresent()) return;
        ClassicGroup group = groupOpt.get();
        if (group.generationId() != request.generationId() || group.protocolName().isEmpty()) return;
        String protocol = group.protocolName().get();
        // The leader assigns from the subscriptions of its JoinGroup response, which a member
        // that joins or leaves after the response does not change.
        Map<String, List<String>> subscriptions = new LinkedHashMap<>();
        if (leader.leaderGeneration == request.generationId() && !leader.leaderSubscriptions.isEmpty()) {
            subscriptions.putAll(leader.leaderSubscriptions);
        } else {
            for (ClassicGroupMember member : group.allMembers()) {
                try {
                    subscriptions.put(member.memberId(), ConsumerProtocol.deserializeSubscription(ByteBuffer.wrap(member.metadata(protocol))).topics());
                } catch (RuntimeException e) {
                    // A member without readable metadata for the protocol is not checked.
                }
            }
        }
        classicAssignmentGeneration = request.generationId();
        classicAssignmentPartitionCounts = new HashMap<>();
        for (List<String> topics : subscriptions.values()) {
            topics.forEach(topic -> classicAssignmentPartitionCounts.put(topic, leader.consumer.partitionCount(topic)));
        }
        // The leader puts the subscriptions in a HashMap, of default capacity, in the order of its
        // JoinGroup response.
        Map<String, List<String>> leaderMap = new HashMap<>();
        subscriptions.forEach(leaderMap::put);
        // The franz-go-like leader runs the cooperative-sticky assignor whatever the group names.
        boolean sticky = leader.franzGoLike || protocol.equals("sticky") || protocol.equals("cooperative-sticky") ||
            protocol.equals(PartialAssignor.NAME);
        boolean takenAsEqual = allSubscriptionsEqual(leaderMap.values());
        boolean equal = new HashSet<>(leaderMap.values().stream().map(HashSet::new).toList()).size() <= 1;
        for (SyncGroupRequestData.SyncGroupRequestAssignment assignment : request.assignments()) {
            List<String> topics = subscriptions.get(assignment.memberId());
            if (topics == null) continue;
            SortedSet<String> outside = new TreeSet<>();
            for (TopicPartition tp : decodeClassicAssignment(assignment.assignment())) {
                if (!topics.contains(tp.topic())) outside.add(tp.toString());
            }
            if (outside.isEmpty()) continue;
            classicAssignedOutsideSubscription.add(assignment.memberId());
            String memberName = drivers.stream().filter(d -> d.consumer.memberId().equals(assignment.memberId()))
                .map(d -> d.name).findFirst().orElse(shortId(assignment.memberId()));
            StringBuilder order = new StringBuilder();
            leaderMap.forEach((memberId, subscription) -> order.append(" ").append(drivers.stream()
                .filter(d -> d.consumer.memberId().equals(memberId)).map(d -> d.name).findFirst().orElse(shortId(memberId)))
                .append(new TreeSet<>(subscription)));
            String detail = "the leader " + leader.name + " assigns " + outside + " to " + memberName + " which subscribes to " +
                new TreeSet<>(topics) + " with " + protocol + " at generation " + request.generationId() +
                "; subscriptions in the order of the leader's map:" + order;
            String kind;
            if (sticky && takenAsEqual && !equal) {
                kind = "classic-assignment-not-subscribed";
            } else if (sticky && !takenAsEqual) {
                kind = "assignment-outside-subscription";
            } else {
                kind = "assignment-outside-subscription-unclassified";
            }
            violation(kind, detail);
        }
        checkStickyOwnedPastPartitionCount(leader, protocol, request);
        checkStaticMembersOwnership(leader, group, request);
    }

    /**
     * Checks that the sticky assignor of the leader does not take as owned a partition past the
     * partition count of its topic, which a member that held it before the topic was re-created
     * with fewer partitions reports: AbstractStickyAssignor counts it in the quota of the member,
     * gives it back to the member, and its general assignment gives a partition to two members.
     */
    private void checkStickyOwnedPastPartitionCount(Driver leader, String protocol, SyncGroupRequestData request) {
        SortedMap<String, SortedSet<String>> past = ownedPastPartitionCount(leader);
        if (past.isEmpty()) return;
        SortedMap<String, SortedSet<String>> assignees = new TreeMap<>();
        SortedSet<String> assignedPast = new TreeSet<>();
        for (SyncGroupRequestData.SyncGroupRequestAssignment assignment : request.assignments()) {
            String name = memberName(assignment.memberId());
            for (TopicPartition tp : decodeClassicAssignment(assignment.assignment())) {
                assignees.computeIfAbsent(tp.toString(), __ -> new TreeSet<>()).add(name);
                if (tp.partition() >= leader.consumer.partitionCount(tp.topic())) assignedPast.add(tp + " to " + name);
            }
        }
        assignees.values().removeIf(names -> names.size() < 2);
        if (assignees.isEmpty() && assignedPast.isEmpty()) return;
        violation("sticky-owned-partition-past-partition-count", "the leader " + leader.name + " assigns with " + protocol +
            " at generation " + request.generationId() + " from owned partitions past the partition count of their topic " +
            past + ":" + (assignedPast.isEmpty() ? "" : " it assigns " + assignedPast) +
            (assignees.isEmpty() ? "" : " it gives partitions to two members " + assignees));
    }

    /**
     * @return The partitions, by member name, that the sticky assignor of the leader takes as
     *         owned although they are past the partition count of their topic in the metadata of
     *         the leader, for the topics that the members subscribe to.
     */
    private SortedMap<String, SortedSet<String>> ownedPastPartitionCount(Driver leader) {
        Set<String> topics = new HashSet<>();
        leader.leaderSubscriptions.values().forEach(topics::addAll);
        SortedMap<String, SortedSet<String>> past = new TreeMap<>();
        leader.leaderOwned.forEach((memberId, owned) -> {
            for (TopicPartition tp : owned) {
                int count = leader.consumer.partitionCount(tp.topic());
                if (topics.contains(tp.topic()) && count > 0 && tp.partition() >= count) {
                    past.computeIfAbsent(memberName(memberId), __ -> new TreeSet<>()).add(tp.toString());
                }
            }
        });
        return past;
    }

    /**
     * @return The partitions, by member name, that the sticky assignor of the leader takes as
     *         previously owned (a claim of a generation below the highest one, see
     *         AbstractStickyAssignor.GeneralAssignmentBuilder#prepopulateCurrentAssignments) by a
     *         member that cannot take part in the reassignment (each of its topics has no
     *         partitions in the metadata of the leader or no other subscriber), for the partitions
     *         of topics that other members subscribe to.
     */
    private SortedMap<String, SortedSet<String>> notReassignablePreviousOwners(Driver leader) {
        Map<String, Integer> subscribers = new HashMap<>();
        leader.leaderSubscriptions.values().forEach(topics -> topics.forEach(topic -> subscribers.merge(topic, 1, Integer::sum)));
        int maxGeneration = leader.leaderOwnedGenerations.values().stream().max(Integer::compare).orElse(-1);
        SortedMap<String, SortedSet<String>> owners = new TreeMap<>();
        leader.leaderOwned.forEach((memberId, owned) -> {
            List<String> topics = leader.leaderSubscriptions.get(memberId);
            if (owned.isEmpty() || topics == null || leader.leaderOwnedGenerations.getOrDefault(memberId, -1) >= maxGeneration ||
                !topics.stream().allMatch(topic -> leader.consumer.partitionCount(topic) == 0 || subscribers.get(topic) == 1)) {
                return;
            }
            for (TopicPartition tp : owned) {
                if (subscribers.getOrDefault(tp.topic(), 0) >= 2) {
                    owners.computeIfAbsent(memberName(memberId), __ -> new TreeSet<>()).add(tp.toString());
                }
            }
        });
        return owners;
    }

    /** The partitions that the assignment of the classic group gives to more than one member, with their members. */
    private SortedMap<String, SortedSet<String>> classicPartitionsAssignedTwice() {
        SortedMap<String, SortedSet<String>> owners = new TreeMap<>();
        coordinator.classicGroup(GROUP_ID).ifPresent(group -> group.allMembers().forEach(member -> {
            for (TopicPartition tp : decodeClassicAssignment(member.assignment())) {
                owners.computeIfAbsent(tp.toString(), __ -> new TreeSet<>()).add(memberName(member.memberId()));
            }
        }));
        owners.values().removeIf(members -> members.size() < 2);
        return owners;
    }

    private String memberName(String memberId) {
        return drivers.stream().filter(d -> d.consumer.memberId().equals(memberId) || d.memberIdsGiven.contains(memberId))
            .map(d -> d.name).findFirst().orElse(shortId(memberId));
    }

    /**
     * @return The partitions that the sticky assignor of the protocol takes as owned by each
     *         member of the JoinGroup response: the eager StickyAssignor reads them from the user
     *         data, CooperativeStickyAssignor from the owned partitions.
     */
    private static Map<String, List<TopicPartition>> stickyOwnedPartitions(String protocol,
                                                                           List<JoinGroupResponseData.JoinGroupResponseMember> members) {
        boolean eager = protocol.equals("sticky");
        if (!eager && !protocol.equals("cooperative-sticky") && !protocol.equals(PartialAssignor.NAME)) return Map.of();
        Map<String, List<TopicPartition>> owned = new LinkedHashMap<>();
        for (JoinGroupResponseData.JoinGroupResponseMember member : members) {
            try {
                ConsumerPartitionAssignor.Subscription subscription = ConsumerProtocol.deserializeSubscription(ByteBuffer.wrap(member.metadata()));
                owned.put(member.memberId(), eager ? EagerStickyOwned.INSTANCE.owned(subscription) :
                    CooperativeStickyOwned.INSTANCE.owned(subscription));
            } catch (RuntimeException e) {
                // A member without readable metadata is not checked.
            }
        }
        return owned;
    }

    /**
     * @return The generation of the claim of each member of the JoinGroup response that the
     *         sticky assignor of the protocol reads, -1 for none.
     */
    private static Map<String, Integer> stickyOwnedGenerations(String protocol, List<JoinGroupResponseData.JoinGroupResponseMember> members) {
        boolean eager = protocol.equals("sticky");
        if (!eager && !protocol.equals("cooperative-sticky") && !protocol.equals(PartialAssignor.NAME)) return Map.of();
        Map<String, Integer> generations = new HashMap<>();
        for (JoinGroupResponseData.JoinGroupResponseMember member : members) {
            try {
                ConsumerPartitionAssignor.Subscription subscription = ConsumerProtocol.deserializeSubscription(ByteBuffer.wrap(member.metadata()));
                generations.put(member.memberId(), eager ? EagerStickyOwned.INSTANCE.generation(subscription) :
                    CooperativeStickyOwned.INSTANCE.generation(subscription));
            } catch (RuntimeException e) {
                // A member without readable metadata is not checked.
            }
        }
        return generations;
    }

    /** The partitions that the eager StickyAssignor takes as owned by a member. */
    private static final class EagerStickyOwned extends StickyAssignor {
        static final EagerStickyOwned INSTANCE = new EagerStickyOwned();

        List<TopicPartition> owned(ConsumerPartitionAssignor.Subscription subscription) {
            return memberData(subscription).partitions;
        }

        int generation(ConsumerPartitionAssignor.Subscription subscription) {
            return memberData(subscription).generation.orElse(-1);
        }
    }

    /** The partitions that CooperativeStickyAssignor takes as owned by a member. */
    private static final class CooperativeStickyOwned extends CooperativeStickyAssignor {
        static final CooperativeStickyOwned INSTANCE = new CooperativeStickyOwned();

        List<TopicPartition> owned(ConsumerPartitionAssignor.Subscription subscription) {
            return memberData(subscription).partitions;
        }

        int generation(ConsumerPartitionAssignor.Subscription subscription) {
            return memberData(subscription).generation.orElse(-1);
        }
    }

    /**
     * AbstractStickyAssignor#allSubscriptionsEqual over the subscriptions in the order that the
     * assignor iterates them: the first subscription that is not empty is the reference.
     */
    private static boolean allSubscriptionsEqual(Collection<List<String>> subscriptions) {
        Set<String> subscribedTopics = new HashSet<>();
        for (List<String> topics : subscriptions) {
            if (subscribedTopics.isEmpty()) {
                subscribedTopics.addAll(topics);
            } else if (!(topics.size() == subscribedTopics.size() && subscribedTopics.containsAll(topics))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Checks that the leader does not give another member a partition that a static member holds:
     * a static member that did not rejoin in time stays in the generation with the subscription
     * of its last JoinGroup, whose owned partitions may miss partitions that it got since.
     */
    private void checkStaticMembersOwnership(Driver leader, ClassicGroup group, SyncGroupRequestData request) {
        Map<TopicPartition, String> assignedTo = new HashMap<>();
        for (SyncGroupRequestData.SyncGroupRequestAssignment assignment : request.assignments()) {
            decodeClassicAssignment(assignment.assignment()).forEach(tp -> assignedTo.put(tp, assignment.memberId()));
        }
        for (ClassicGroupMember member : group.allMembers()) {
            if (!member.isStaticMember()) continue;
            Driver owner = drivers.stream().filter(d -> !d.consumer.isClosed() && d.consumer.memberId().equals(member.memberId()))
                .findFirst().orElse(null);
            if (owner == null) continue;
            Set<TopicPartition> reported;
            try {
                reported = new HashSet<>(ConsumerProtocol.deserializeSubscription(
                    ByteBuffer.wrap(member.metadata(group.protocolName().get()))).ownedPartitions());
            } catch (RuntimeException e) {
                continue;
            }
            SortedSet<String> moved = new TreeSet<>();
            for (TopicPartition tp : owner.consumer.assignedPartitions()) {
                String assignee = assignedTo.get(tp);
                if (assignee != null && !assignee.equals(member.memberId()) && !reported.contains(tp)) moved.add(tp.toString());
            }
            if (!moved.isEmpty()) {
                violation("static-member-stale-subscription", "the leader " + leader.name + " gives " + moved + " held by the static member " +
                    owner.name + " (" + owner.consumer.stateName() + " at generation " + owner.consumer.memberEpoch() + ") to other members " +
                    "at generation " + request.generationId() + ": the group has its subscription of an older JoinGroup, with owned " +
                    new TreeSet<>(reported.stream().map(TopicPartition::toString).toList()));
            }
        }
    }

    /**
     * @return The topics that a JoinGroup without member id of a static member subscribes to and
     *         the member that it replaces in a stable classic group did not, if any.
     */
    private Optional<Set<String>> changedStaticSubscription(String memberId, JoinGroupRequestData request) {
        Optional<ClassicGroup> group = coordinator.classicGroup(GROUP_ID);
        if (group.isEmpty() || !group.get().isInState(ClassicGroupState.STABLE) || group.get().protocolName().isEmpty() ||
            !group.get().hasMember(memberId)) {
            return Optional.empty();
        }
        String protocol = group.get().protocolName().get();
        JoinGroupRequestData.JoinGroupRequestProtocol requested = request.protocols().find(protocol);
        if (requested == null) return Optional.empty();
        try {
            Set<String> before = new TreeSet<>(ConsumerProtocol.deserializeSubscription(
                ByteBuffer.wrap(group.get().member(memberId).metadata(protocol))).topics());
            Set<String> after = new TreeSet<>(ConsumerProtocol.deserializeSubscription(ByteBuffer.wrap(requested.metadata())).topics());
            // The topics that the member adds or removes.
            Set<String> changed = new TreeSet<>(after);
            changed.removeAll(before);
            before.removeAll(after);
            changed.addAll(before);
            return changed.isEmpty() ? Optional.empty() : Optional.of(changed);
        } catch (RuntimeException e) {
            return Optional.empty();
        }
    }

    /**
     * @return The state of the member in the consumer group, for the trace; empty if none.
     */
    private String describeConsumerGroupMember(String memberId) {
        ConsumerGroupMember member = memberId.isEmpty() ? null : member(memberId);
        if (member == null) return "";
        return "epoch " + member.memberEpoch() + "/" + member.previousMemberEpoch() + " " + member.state() + " assigned " +
            describe(member.assignedPartitions()) + " pending revocation " + describe(member.partitionsPendingRevocation());
    }

    private Set<String> consumerGroupMemberIds() {
        return coordinator.consumerGroup(GROUP_ID).map(g -> (Set<String>) new TreeSet<>(g.members().keySet())).orElse(Set.of());
    }

    private Set<String> classicGroupMemberIds() {
        return coordinator.classicGroup(GROUP_ID).map(g -> g.allMembers().stream().map(ClassicGroupMember::memberId)
            .collect(Collectors.toCollection(TreeSet::new))).map(ids -> (Set<String>) ids).orElse(Set.of());
    }

    /**
     * A JoinGroup without member id of a static consumer that stopped, which the network delayed,
     * replaces the static member of its instance when the coordinator processes it: the
     * coordinator fences the running instance with the same group.instance.id that owns that
     * member, as it fences any other instance.
     */
    private void markReplacedByStoppedInstance(Driver stopped, String instanceId) {
        Optional<String> replaced = staticMemberId(instanceId);
        if (replaced.isEmpty()) return;
        String memberId = replaced.get();
        for (Driver d : drivers) {
            if (d == stopped || d.consumer.isClosed() || !instanceId.equals(d.instanceId)) continue;
            if (d.joinMemberId.equals(memberId) || d.consumer.memberId().equals(memberId) ||
                d.memberIdsGiven.contains(memberId) || d.memberIdsCreated.contains(memberId)) {
                d.replacedByStoppedInstance = true;
                count("expected:replaced-by-stopped-instance");
                trace("the JoinGroup of " + stopped.name + " that stopped replaces the static member " + shortId(memberId) +
                    " of " + d.name + " (" + instanceId + ")");
            }
        }
    }

    private ConsumerGroupMember member(String memberId) {
        return coordinator.consumerGroup(GROUP_ID).map(g -> g.members().get(memberId)).orElse(null);
    }

    /**
     * @return The member id of the static member of the instance in the group, if any.
     */
    private Optional<String> staticMemberId(String instanceId) {
        Optional<ConsumerGroup> consumerGroup = coordinator.consumerGroup(GROUP_ID);
        if (consumerGroup.isPresent()) {
            return Optional.ofNullable(consumerGroup.get().staticMember(instanceId)).map(ConsumerGroupMember::memberId);
        }
        return coordinator.classicGroup(GROUP_ID).map(g -> g.staticMemberId(instanceId));
    }

    /**
     * @return The type of the group: consumer, classic or none.
     */
    private String groupType() {
        if (coordinator.consumerGroup(GROUP_ID).isPresent()) return "consumer";
        return coordinator.classicGroup(GROUP_ID).isPresent() ? "classic" : "none";
    }

    /**
     * @return The reason why the coordinator documents that it does not convert the classic group
     *         to a consumer group for a member of the consumer protocol that joins, if any: the
     *         migration policy does not allow the upgrade, the group has more members than
     *         group.consumer.max.size, or an assignment carries user data of a custom assignor
     *         (GroupMetadataManager#validateOnlineUpgrade and ConsumerGroup#fromClassicGroup).
     */
    private Optional<String> upgradeRefusal() {
        Optional<ClassicGroup> group = coordinator.classicGroup(GROUP_ID);
        if (group.isEmpty() || group.get().isInState(ClassicGroupState.EMPTY) || coordinator.consumerGroup(GROUP_ID).isPresent()) {
            return Optional.empty();
        }
        if (!params.upgradeEnabled()) return Optional.of("upgrade-disabled");
        if (group.get().numMembers() > params.consumerGroupMaxSize) return Optional.of("group-size");
        for (ClassicGroupMember member : group.get().allMembers()) {
            byte[] assignment = member.assignment();
            if (assignment == null || assignment.length == 0) continue;
            ByteBuffer userData = ConsumerProtocol.deserializeConsumerProtocolAssignment(ByteBuffer.wrap(assignment)).userData();
            if (userData != null && userData.hasRemaining()) return Optional.of("custom-assignor-user-data");
        }
        return Optional.empty();
    }

    /**
     * Checks a JoinGroup that the coordinator rejects with an error that it documents for the
     * request: a session timeout out of the bounds of the coordinator, a group at its maximum
     * size, or a non-empty consumer group that the migration policy keeps from classic members.
     * The consumer fails.
     */
    private void checkRejectedClassicJoin(Driver driver, JoinGroupRequestData request, JoinGroupResponseData response,
                                          boolean toNonEmptyConsumerGroup, boolean groupFull) {
        Errors error = Errors.forCode(response.errorCode());
        if (error == Errors.GROUP_MAX_SIZE_REACHED) {
            checkGroupFull(driver, groupFull);
            return;
        }
        if (error == Errors.INVALID_SESSION_TIMEOUT) {
            if (request.sessionTimeoutMs() < CLASSIC_MIN_SESSION_TIMEOUT_MS || request.sessionTimeoutMs() > params.classicMaxSessionTimeoutMs) {
                expectFailure(driver, "invalid-session-timeout");
            } else {
                violation("invalid-session-timeout", driver.name + " JoinGroup with session timeout " + request.sessionTimeoutMs() +
                    " gets INVALID_SESSION_TIMEOUT");
            }
        } else if (error == Errors.INCONSISTENT_GROUP_PROTOCOL && toNonEmptyConsumerGroup && params.migrationPolicy.equals("disabled")) {
            expectFailure(driver, "classic-join-refused:migration-disabled");
        }
    }

    /**
     * @return True if the group has as many members as its type allows: a member that joins may
     *         get GROUP_MAX_SIZE_REACHED (GroupMetadataManager#acceptJoiningMember and
     *         #throwIfConsumerGroupIsFull).
     */
    private boolean groupFull() {
        Optional<ConsumerGroup> consumerGroup = coordinator.consumerGroup(GROUP_ID);
        if (consumerGroup.isPresent()) return consumerGroup.get().numMembers() >= params.consumerGroupMaxSize;
        return coordinator.classicGroup(GROUP_ID).map(g ->
            g.numMembers() >= params.classicGroupMaxSize || g.numAwaitingJoinResponse() >= params.classicGroupMaxSize).orElse(false);
    }

    /**
     * @return True if a member of the consumer protocol that joins finds the consumer group full:
     *         the consumer group, or the classic group that it converts, has as many members as
     *         group.consumer.max.size.
     */
    private boolean consumerGroupFull() {
        Optional<ConsumerGroup> consumerGroup = coordinator.consumerGroup(GROUP_ID);
        if (consumerGroup.isPresent()) return consumerGroup.get().numMembers() >= params.consumerGroupMaxSize;
        return coordinator.classicGroup(GROUP_ID).filter(g -> !g.isInState(ClassicGroupState.EMPTY))
            .map(g -> g.numMembers() >= params.consumerGroupMaxSize).orElse(false);
    }

    private void checkGroupFull(Driver driver, boolean groupFull) {
        if (groupFull) {
            expectFailure(driver, "group-max-size");
        } else {
            violation("group-max-size", driver.name + " gets GROUP_MAX_SIZE_REACHED from a group with fewer members than its maximum");
        }
    }

    private void expectFailure(Driver driver, String reason) {
        driver.expectedFailure = reason;
        count("expected:" + reason);
        trace(driver.name + " fails as documented: " + reason);
    }

    /**
     * A member of the consumer protocol that joins a classic group got GROUP_ID_NOT_FOUND: checks
     * that the coordinator documents this refusal. The consumer fails.
     */
    private void checkRefusedUpgrade(Driver driver, Optional<String> refusal) {
        if (refusal.isPresent()) {
            expectFailure(driver, "upgrade-refused:" + refusal.get());
        } else if (coordinator.classicGroup(GROUP_ID).isPresent()) {
            violation("upgrade-refused", driver.name + " gets GROUP_ID_NOT_FOUND when it joins the classic group in " +
                coordinator.classicGroup(GROUP_ID).get().currentState() + " although the policy " + params.migrationPolicy +
                " allows the upgrade");
        }
    }

    /**
     * @return The protocols that the group knows for each of its classic members, by member id.
     */
    private Map<String, Set<String>> classicMemberProtocols() {
        Map<String, Set<String>> protocols = new HashMap<>();
        Optional<ConsumerGroup> consumerGroup = coordinator.consumerGroup(GROUP_ID);
        if (consumerGroup.isPresent()) {
            // The classic members of a consumer group, whose protocols the group keeps in their
            // classic member metadata.
            consumerGroup.get().members().values().forEach(member -> member.supportedClassicProtocols().ifPresent(list ->
                protocols.put(member.memberId(), list.stream().map(protocol -> protocol.name()).collect(Collectors.toSet()))));
            return protocols;
        }
        coordinator.classicGroup(GROUP_ID).ifPresent(group -> group.allMembers().forEach(member ->
            protocols.put(member.memberId(), ClassicGroupMember.plainProtocolSet(member.supportedProtocols()))));
        // The classic members of a consumer group.
        coordinator.consumerGroup(GROUP_ID).ifPresent(group -> group.members().values().forEach(member ->
            member.classicMemberMetadata().ifPresent(metadata -> protocols.put(member.memberId(),
                metadata.supportedProtocols().stream().map(p -> p.name()).collect(Collectors.toSet())))));
        return protocols;
    }

    /**
     * Checks that a group accepts a classic member that lists a protocol that all its classic
     * members list, as their consumers configure them, rather than as the group knows them.
     */
    private void checkRejectedJoin(Driver driver, JoinGroupRequestData request, Map<String, Set<String>> knownProtocols) {
        if (knownProtocols.isEmpty()) return;
        Set<String> common = new LinkedHashSet<>(ClassicGroupMember.plainProtocolSet(request.protocols()));
        List<String> forgotten = new ArrayList<>();
        for (Map.Entry<String, Set<String>> member : knownProtocols.entrySet()) {
            // The consumer whose JoinGroup added the member, also when the response did not reach
            // it, e.g. the write timed out: the group knows the consumer's protocols unless it
            // loaded the member. A member that the consumer replaced with a new member id still
            // has the consumer's protocols.
            Driver owner = drivers.stream().filter(d -> d.async == null &&
                    (d.joinMemberId.equals(member.getKey()) || d.memberIdsGiven.contains(member.getKey()) ||
                        d.memberIdsCreated.contains(member.getKey())))
                .findFirst().orElse(null);
            // A member that no JoinGroup of a consumer added.
            if (owner == null) {
                common.retainAll(member.getValue());
                continue;
            }
            common.retainAll(owner.classicAssignors);
            if (!member.getValue().containsAll(owner.classicAssignors)) {
                forgotten.add(owner.name + " lists " + owner.classicAssignors + " but the group knows " + new TreeSet<>(member.getValue()));
            }
        }
        if (!common.isEmpty() && !forgotten.isEmpty()) {
            violation("join-rejected-after-load", driver.name + " JoinGroup with " + ClassicGroupMember.plainProtocolSet(request.protocols()) +
                " gets INCONSISTENT_GROUP_PROTOCOL from the " + groupType() + " group although every member lists " + common + ": " +
                String.join(", ", forgotten));
        }
    }

    /**
     * Lists range before cooperative-sticky in the JoinGroup request of a consumer like franz-go,
     * see {@link Driver#franzGoLike}.
     */
    private static void listRangeFirst(Driver driver, JoinGroupRequestData request, String groupType) {
        JoinGroupRequestData.JoinGroupRequestProtocol cooperative = request.protocols().find("cooperative-sticky");
        byte[] rangeMetadata = cooperative.metadata();
        if (groupType.equals("consumer") && "cooperative-sticky".equals(driver.joinProtocol)) {
            short version = ConsumerProtocol.deserializeVersion(ByteBuffer.wrap(cooperative.metadata()));
            ConsumerPartitionAssignor.Subscription subscription =
                ConsumerProtocol.deserializeSubscription(ByteBuffer.wrap(cooperative.metadata()));
            rangeMetadata = Utils.toArray(ConsumerProtocol.serializeSubscription(new ConsumerPartitionAssignor.Subscription(
                subscription.topics(),
                null,
                List.of(),
                subscription.generationId().orElse(-1),
                subscription.rackId()
            ), version));
        }
        JoinGroupRequestData.JoinGroupRequestProtocolCollection protocols = new JoinGroupRequestData.JoinGroupRequestProtocolCollection();
        protocols.add(new JoinGroupRequestData.JoinGroupRequestProtocol().setName("range").setMetadata(rangeMetadata));
        for (JoinGroupRequestData.JoinGroupRequestProtocol protocol : request.protocols()) {
            protocols.add(protocol.duplicate());
        }
        request.setProtocols(protocols);
    }

    /**
     * Checks that a classic JoinGroup that the consumer gave up on does not take from its member
     * of a consumer group the partitions that the consumer holds: its owned partitions predate
     * the ones that the consumer got since, and the group releases any partition pending
     * revocation that they do not list (CurrentAssignmentBuilder#ownsRevokedPartitions).
     */
    private void checkReleasedByStaleJoin(Driver driver, JoinGroupRequestData request, ConsumerGroupMember before) {
        if (before == null || driver.consumer.isClosed()) return;
        ConsumerGroupMember after = coordinator.consumerGroup(GROUP_ID).map(g -> g.members().get(before.memberId())).orElse(null);
        if (after == null) return;
        SortedSet<String> released = new TreeSet<>();
        for (TopicPartition tp : driver.consumer.assignedPartitions()) {
            // The partitions of a deleted topic leave the assignment whatever the request.
            if (cluster.exists(tp.topic(), tp.partition()) && ownsByName(before, tp.topic(), tp.partition()) &&
                !ownsByName(after, tp.topic(), tp.partition())) {
                released.add(tp.toString());
            }
        }
        if (!released.isEmpty()) {
            violation("released-by-stale-join", driver.name + " JoinGroup with owned " + ownedPartitions(request) + ", which the " +
                "client gave up on, releases " + released + " from the member at epoch " + after.memberEpoch() + " while the " +
                "client holds them");
        }
    }

    /**
     * Checks that a consumer group keeps the partitions that a classic member reports as owned in
     * any of its protocols: the member holds them until it revokes them.
     */
    private void checkOwnedPartitionsOfEveryProtocol(Driver driver, JoinGroupRequestData request, JoinGroupResponseData response) {
        Map<String, SortedSet<String>> ownedByProtocol = ownedByProtocol(request);
        if (ownedByProtocol.size() < 2) return;
        Iterator<Map.Entry<String, SortedSet<String>>> it = ownedByProtocol.entrySet().iterator();
        Map.Entry<String, SortedSet<String>> first = it.next();
        SortedSet<String> notInFirst = new TreeSet<>();
        while (it.hasNext()) notInFirst.addAll(it.next().getValue());
        notInFirst.removeAll(first.getValue());
        if (notInFirst.isEmpty()) return;
        ConsumerGroupMember member = coordinator.consumerGroup(GROUP_ID).map(g -> g.members().get(response.memberId())).orElse(null);
        if (member == null) return;
        SortedSet<String> released = new TreeSet<>();
        for (String partition : notInFirst) {
            int dash = partition.lastIndexOf('-');
            String topic = partition.substring(0, dash);
            if (!ownsByName(member, topic, Integer.parseInt(partition.substring(dash + 1)))) released.add(partition);
        }
        if (!released.isEmpty()) {
            violation("owned-partitions-of-first-protocol", driver.name + " joins the consumer group with owned " + notInFirst +
                " in its other protocols but not in its first protocol " + first.getKey() + "; the coordinator releases " +
                released + " while the member holds them, at epoch " + response.generationId());
        }
    }

    /**
     * Checks that a static leader that joins a stable classic group again, and that the
     * coordinator tells to skip the assignment (KIP-814), keeps an assignment that matches the
     * topics: the leader takes the current metadata as the one of the assignment, so it never
     * rebalances for the topics that changed since the last assignment.
     */
    private void checkSkippedAssignment(Driver leader, JoinGroupResponseData response, Set<String> ignoredSubscription, boolean toldLeader) {
        ClassicGroup group = coordinator.classicGroup(GROUP_ID).orElse(null);
        if (group == null) return;
        Set<String> subscribed = new TreeSet<>();
        // A JoinGroup response before v9 lists no members: the group knows their subscriptions.
        List<byte[]> metadata = response.members().isEmpty() ?
            group.allMembers().stream().map(member -> member.supportedProtocols().find(group.protocolName().orElse("")))
                .filter(Objects::nonNull).map(JoinGroupRequestData.JoinGroupRequestProtocol::metadata).toList() :
            response.members().stream().map(JoinGroupResponseData.JoinGroupResponseMember::metadata).toList();
        for (byte[] memberMetadata : metadata) {
            ConsumerProtocolSubscriptionView subscription = ConsumerProtocolSubscriptionView.of(memberMetadata);
            if (subscription != null) subscribed.addAll(subscription.topics);
        }
        subscribed.removeAll(ignoredSubscription);
        Set<TopicPartition> assigned = new HashSet<>();
        group.allMembers().forEach(member -> assigned.addAll(decodeClassicAssignment(member.assignment())));
        assigned.removeIf(tp -> ignoredSubscription.contains(tp.topic()));
        Set<TopicPartition> expected = new HashSet<>();
        for (String topic : subscribed) {
            for (int p = 0; p < cluster.partitionCount(topic); p++) expected.add(new TopicPartition(topic, p));
        }
        // A partition that no longer exists, or one of a subscribed topic that the assignment
        // lacks; the partitions of a topic that a member no longer subscribes to still exist.
        SortedSet<String> gone = new TreeSet<>();
        assigned.stream().filter(tp -> !cluster.exists(tp.topic(), tp.partition())).forEach(tp -> gone.add(tp.toString()));
        SortedSet<String> missing = new TreeSet<>();
        expected.stream().filter(tp -> !assigned.contains(tp)).forEach(tp -> missing.add(tp.toString()));
        if (gone.isEmpty() && missing.isEmpty()) return;
        // The leader skips the assignment for the topics that changed since the leader of the
        // generation computed it: the partitions of a topic deleted since, or created or grown
        // since, which the leader's metadata did not have then. Another missing partition is not
        // a change of the topics, e.g. a generation whose assignment no leader computed.
        boolean topicChanges = classicAssignmentGeneration == response.generationId() && missing.stream().allMatch(partition -> {
            int separator = partition.lastIndexOf('-');
            Integer countThen = classicAssignmentPartitionCounts.get(partition.substring(0, separator));
            return countThen != null && Integer.parseInt(partition.substring(separator + 1)) >= countThen;
        });
        if (!topicChanges) {
            count("unexplained-skipped-assignment");
            trace(leader.name + " joins the stable classic group again and leads generation " + response.generationId() +
                " whose assignment has " + gone + " that no longer exist and lacks " + missing + ", not all from topic changes");
            return;
        }
        skippedAssignmentGeneration = response.generationId();
        if (!toldLeader) {
            // KIP-814 lets only JoinGroup v9 and above skip the assignment.
            violation("static-leader-unaware-before-v9", leader.name + " (static " + leader.instanceId + ") joins the stable classic " +
                "group again and leads generation " + response.generationId() + " but its JoinGroup response names the previous " +
                "leader " + shortId(response.leader()) + ": the assignment has " + gone + " that no longer exist and lacks " + missing +
                ", and no member rebalances for the topics that changed");
            return;
        }
        violation("static-leader-skips-metadata-change", leader.name + " (static " + leader.instanceId + ") joins the stable classic " +
            "group again and leads generation " + response.generationId() + " with skipAssignment: the assignment has " + gone +
            " that no longer exist and lacks " + missing + ", and the leader takes the current metadata as the one of the assignment");
    }

    /**
     * Classifies a SyncGroup that gets INCONSISTENT_GROUP_PROTOCOL: the request names the protocol
     * of the member's last JoinGroup response.
     */
    private void checkSyncProtocol(Driver driver, SyncGroupRequestData request, String groupType, String classicState) {
        String detail = driver.name + " SyncGroup at generation " + request.generationId() + " with protocol " +
            request.protocolName() + " (assignors " + driver.classicAssignors + ") gets INCONSISTENT_GROUP_PROTOCOL from the " +
            groupType + " group" + (classicState.isEmpty() ? "" : " in " + classicState) + " after the " + driver.joinGroupType +
            " group answered its JoinGroup";
        if (groupType.equals("consumer") && "classic".equals(driver.joinGroupType)) {
            violation("sync-protocol-after-upgrade", detail);
        } else if (groupType.equals("classic") && "consumer".equals(driver.joinGroupType)) {
            violation(classicState.equals(ClassicGroupState.PREPARING_REBALANCE.toString()) ?
                "sync-protocol-after-downgrade" : "sync-protocol-after-static-downgrade", detail);
        } else {
            violation("sync-protocol-inconsistent", detail);
        }
    }

    private void traceHeartbeat(Driver driver, ConsumerGroupHeartbeatRequestData request, ConsumerGroupHeartbeatResponseData response) {
        Errors error = Errors.forCode(response.errorCode());
        if (request.memberEpoch() < 0 && driver.leaveAppendFailed) {
            driver.leaveAppendFailed = false;
            violation("failed-leave-ghost", driver.name + " left with epoch " + request.memberEpoch() +
                " but the write failed: the member stays without session timeout");
        }
        if (request.memberEpoch() == -1 && driver.instanceId == null && driver.closeOperation == CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP) {
            violation("remain-in-group-left", driver.name + " closed with REMAIN_IN_GROUP but sent a heartbeat to leave the group");
        }
        if (error == Errors.GROUP_ID_NOT_FOUND && request.memberEpoch() > 0) {
            violation("heartbeat-after-downgrade", driver.name + " heartbeat at epoch " + request.memberEpoch() +
                " gets GROUP_ID_NOT_FOUND: the group was converted to a classic group after the member was removed");
        }
        count("heartbeat:" + error);
        StringBuilder line = new StringBuilder(driver.name).append(" HB epoch ").append(request.memberEpoch());
        if (request.topicPartitions() != null) line.append(" owned ").append(describe(request.topicPartitions()));
        if (request.subscribedTopicNames() != null) line.append(" topics ").append(request.subscribedTopicNames());
        if (request.subscribedTopicRegex() != null) line.append(" regex '").append(request.subscribedTopicRegex()).append("'");
        if (request.serverAssignor() != null) line.append(" assignor ").append(request.serverAssignor());
        line.append(" -> ").append(error);
        if (error == Errors.NONE) {
            line.append(" epoch ").append(response.memberEpoch());
            if (response.assignment() != null) {
                line.append(" assignment ").append(describeAssignment(response.assignment()));
            }
        }
        trace(line.toString());
    }

    private void traceJoin(Driver driver, JoinGroupRequestData request, JoinGroupResponseData response) {
        Errors error = Errors.forCode(response.errorCode());
        count("join:" + error);
        StringBuilder line = new StringBuilder(driver.name).append(" JOIN ")
            .append(request.memberId().isEmpty() ? "new member" : shortId(request.memberId()));
        for (JoinGroupRequestData.JoinGroupRequestProtocol protocol : request.protocols()) {
            ConsumerProtocolSubscriptionView subscription = ConsumerProtocolSubscriptionView.of(protocol.metadata());
            if (subscription != null) {
                line.append(" topics ").append(subscription.topics).append(" owned ").append(subscription.owned);
                break;
            }
        }
        Map<String, SortedSet<String>> ownedByProtocol = ownedByProtocol(request);
        if (new HashSet<>(ownedByProtocol.values()).size() > 1) line.append(" (owned by protocol ").append(ownedByProtocol).append(")");
        line.append(" -> ").append(error);
        if (error == Errors.NONE) {
            line.append(" member ").append(shortId(response.memberId()));
            line.append(" generation ").append(response.generationId()).append(" protocol ").append(response.protocolName());
            if (response.leader().equals(response.memberId())) line.append(" leader of ").append(response.members().size());
        } else if (error == Errors.MEMBER_ID_REQUIRED) {
            line.append(" ").append(shortId(response.memberId()));
        }
        trace(line.toString());
    }

    private void traceSync(Driver driver, SyncGroupRequestData request, SyncGroupResponseData response) {
        Errors error = Errors.forCode(response.errorCode());
        count("sync:" + error);
        StringBuilder line = new StringBuilder(driver.name).append(" SYNC generation ").append(request.generationId());
        if (!request.assignments().isEmpty()) line.append(" with ").append(request.assignments().size()).append(" assignments");
        line.append(" -> ").append(error);
        if (error == Errors.NONE) line.append(" assignment ").append(describeClassicAssignment(response.assignment()));
        trace(line.toString());
    }

    private void traceLeave(Driver driver, LeaveGroupRequestData request, LeaveGroupResponseData response) {
        Errors error = Errors.forCode(response.errorCode());
        for (LeaveGroupResponseData.MemberResponse member : response.members()) {
            if (member.errorCode() != Errors.NONE.code()) error = Errors.forCode(member.errorCode());
        }
        count("leave:" + error);
        if (driver.leaveAppendFailed) {
            driver.leaveAppendFailed = false;
            violation("failed-leave-ghost", driver.name + " left with a LeaveGroup request but the write failed: " +
                "the member stays without session timeout");
        }
        if (driver.instanceId == null && driver.closeOperation == CloseOptions.GroupMembershipOperation.REMAIN_IN_GROUP) {
            violation("remain-in-group-left", driver.name + " closed with REMAIN_IN_GROUP but sent a LeaveGroup request");
        }
        trace(driver.name + " LEAVE " + request.members().stream().map(m -> shortId(m.memberId())).toList() + " -> " + error);
    }

    private static String shortId(String memberId) {
        return memberId.length() > 4 ? memberId.substring(memberId.length() - 4) : memberId;
    }

    /**
     * The topics and owned partitions of a classic subscription, for the trace.
     */
    private static final class ConsumerProtocolSubscriptionView {
        final List<String> topics;
        final SortedSet<String> owned;

        private ConsumerProtocolSubscriptionView(List<String> topics, SortedSet<String> owned) {
            this.topics = topics;
            this.owned = owned;
        }

        static ConsumerProtocolSubscriptionView of(byte[] metadata) {
            try {
                var subscription = ConsumerProtocol.deserializeSubscription(ByteBuffer.wrap(metadata));
                SortedSet<String> owned = new TreeSet<>();
                subscription.ownedPartitions().forEach(tp -> owned.add(tp.toString()));
                return new ConsumerProtocolSubscriptionView(new ArrayList<>(new TreeSet<>(subscription.topics())), owned);
            } catch (RuntimeException e) {
                return null;
            }
        }
    }

    /**
     * @return The owned partitions that the JoinGroup request reports in any of its protocols.
     */
    private static SortedSet<String> ownedPartitions(JoinGroupRequestData request) {
        SortedSet<String> owned = new TreeSet<>();
        ownedByProtocol(request).values().forEach(owned::addAll);
        return owned;
    }

    /**
     * @return The owned partitions in the metadata of each protocol of the JoinGroup request, in
     *         the order of the request.
     */
    private static Map<String, SortedSet<String>> ownedByProtocol(JoinGroupRequestData request) {
        Map<String, SortedSet<String>> owned = new LinkedHashMap<>();
        for (JoinGroupRequestData.JoinGroupRequestProtocol protocol : request.protocols()) {
            ConsumerProtocolSubscriptionView subscription = ConsumerProtocolSubscriptionView.of(protocol.metadata());
            if (subscription != null) owned.put(protocol.name(), subscription.owned);
        }
        return owned;
    }

    private static SortedSet<String> describeClassicAssignment(byte[] assignment) {
        SortedSet<String> result = new TreeSet<>();
        decodeClassicAssignment(assignment).forEach(tp -> result.add(tp.toString()));
        return result;
    }

    private static Set<TopicPartition> decodeClassicAssignment(byte[] assignment) {
        if (assignment == null || assignment.length < 2) return Set.of();
        return new HashSet<>(ConsumerProtocol.deserializeAssignment(ByteBuffer.wrap(assignment)).partitions());
    }

    private void traceCommit(Driver driver, OffsetCommitRequestData request, OffsetCommitResponseData response) {
        StringBuilder line = new StringBuilder(driver.name).append(" commit epoch ").append(request.generationIdOrMemberEpoch());
        for (OffsetCommitResponseData.OffsetCommitResponseTopic topic : response.topics()) {
            for (OffsetCommitResponseData.OffsetCommitResponsePartition partition : topic.partitions()) {
                Errors error = Errors.forCode(partition.errorCode());
                count("commit:" + error);
                line.append(" ").append(topic.name()).append("-").append(partition.partitionIndex()).append("=").append(error);
            }
        }
        trace(line.toString());
    }

    /**
     * Checks the committed offsets that a consumer fetches to start consuming from: an offset
     * that was committed for a deleted topic of the same name is not returned for the topic
     * created again.
     */
    private void checkFetchedOffsets(Driver driver, OffsetFetchResponseData.OffsetFetchResponseGroup response) {
        if (response.errorCode() != Errors.NONE.code()) return;
        for (OffsetFetchResponseData.OffsetFetchResponseTopics topic : response.topics()) {
            String name = topic.name() != null && !topic.name().isEmpty() ? topic.name() : cluster.topicName(topic.topicId()).orElse("");
            Optional<Uuid> current = name.isEmpty() ? Optional.empty() : cluster.topicId(name);
            if (current.isEmpty()) continue;
            for (OffsetFetchResponseData.OffsetFetchResponsePartitions partition : topic.partitions()) {
                if (partition.errorCode() != Errors.NONE.code() || partition.committedOffset() < 0) continue;
                CommitEntry last = lastCommits.get(name + "-" + partition.partitionIndex());
                if (last == null) continue;
                if (last.topicId().equals(current.get())) {
                    if (last.ofDeletedTopic()) count("explained:fetched-offset:commit-of-deleted-topic-stored-under-new-id");
                    continue;
                }
                String detail = driver.name + " fetches the committed offset " + partition.committedOffset() + " of " + name + "-" +
                    partition.partitionIndex() + " (topic " + HeartbeatSimCluster.shortId(current.get()) + ") to start from; " +
                    last.committer() + " committed it at " + last.timeMs() + " ms for the deleted topic " +
                    HeartbeatSimCluster.shortId(last.topicId());
                if (topicsWithKeptOffsets.contains(last.topicId())) {
                    violation("deleted-topic-offsets-kept", detail + ", whose offsets a coordinator kept because the deletion of the " +
                        "topic failed on it");
                } else {
                    violation("offset-of-deleted-topic", detail);
                }
            }
        }
    }

    private String topicName(Uuid topicId) {
        return cluster.nameOf(topicId);
    }

    private String describe(List<ConsumerGroupHeartbeatRequestData.TopicPartitions> partitions) {
        SortedSet<String> result = new TreeSet<>();
        for (ConsumerGroupHeartbeatRequestData.TopicPartitions tp : partitions) {
            for (int p : tp.partitions()) result.add(topicName(tp.topicId()) + "-" + p);
        }
        return result.toString();
    }

    private String describe(Map<Uuid, Map<Integer, Integer>> partitions) {
        SortedSet<String> result = new TreeSet<>();
        partitions.forEach((topicId, epochs) -> epochs.keySet().forEach(p -> result.add(topicName(topicId) + "-" + p)));
        return result.toString();
    }

    private String describeTarget(ConsumerGroup group, String memberId) {
        SortedSet<String> result = new TreeSet<>();
        group.targetAssignment(memberId).partitions().forEach((topicId, partitions) ->
            partitions.forEach(p -> result.add(topicName(topicId) + "-" + p)));
        return result.toString();
    }

    private String describeAssignment(ConsumerGroupHeartbeatResponseData.Assignment assignment) {
        SortedSet<String> result = new TreeSet<>();
        for (var tp : assignment.topicPartitions()) {
            for (int p : tp.partitions()) result.add(topicName(tp.topicId()) + "-" + p);
        }
        return result.toString();
    }

    // ---------------------------------------------------------------------------------------------
    // Invariants.
    // ---------------------------------------------------------------------------------------------

    private static boolean contains(Map<Uuid, Map<Integer, Integer>> partitions, Uuid topicId, int partition) {
        Map<Integer, Integer> p = partitions.get(topicId);
        return p != null && p.containsKey(partition);
    }

    /**
     * @return True if the member owns the partition of a topic with this name, under any of the
     *         ids that the name had.
     */
    private boolean ownsByName(ConsumerGroupMember member, String topic, int partition) {
        for (Uuid topicId : cluster.idsOf(topic)) {
            if (owns(member, topicId, partition)) return true;
        }
        return false;
    }

    /**
     * @return True if the partition is assigned to the member or pending revocation.
     */
    private static boolean owns(ConsumerGroupMember member, Uuid topicId, int partition) {
        return member != null && (contains(member.assignedPartitions(), topicId, partition) ||
            contains(member.partitionsPendingRevocation(), topicId, partition));
    }

    /**
     * A consumer is a member in good standing if its next heartbeat would be accepted: the
     * coordinator knows its member id and its epoch is the current one, or the previous one with
     * owned partitions that are all assigned (a heartbeat after an error carries them).
     */
    private boolean inGoodStanding(SimGroupConsumer consumer, ConsumerGroup group) {
        if (consumer.isClosed()) return false;
        int epoch = consumer.memberEpoch();
        if (epoch <= 0) return false;
        ConsumerGroupMember member = group.members().get(consumer.memberId());
        if (member == null) return false;
        if (epoch == member.memberEpoch()) return true;
        // A classic member has no previous epoch to send again.
        if (!(consumer instanceof SimConsumer async)) return false;
        if (epoch < member.memberEpoch() && epoch == member.previousMemberEpoch()) {
            for (Map.Entry<Uuid, SortedSet<Integer>> entry : async.currentAssignment().entrySet()) {
                for (int partition : entry.getValue()) {
                    if (!contains(member.assignedPartitions(), entry.getKey(), partition)) return false;
                }
            }
            return true;
        }
        return false;
    }

    /**
     * Checks the invariants after a step of the simulation.
     */
    private String lastGroupType = "none";
    private Set<String> lastMembers = Set.of();

    /** A classic member of a consumer group: its epoch and the partitions that it has, by name. */
    private record ClassicMemberState(int epoch, Set<String> assigned) { }

    // The classic members of the consumer group as of the previous event, by member id.
    private Map<String, ClassicMemberState> lastClassicMembers = Map.of();


    private Map<String, ClassicMemberState> classicMembers(ConsumerGroup group) {
        Map<String, ClassicMemberState> members = new HashMap<>();
        group.members().forEach((memberId, member) -> {
            if (!member.useClassicProtocol()) return;
            Set<String> assigned = new TreeSet<>();
            member.assignedPartitions().forEach((topicId, partitions) -> partitions.keySet().forEach(p -> {
                if (cluster.exists(topicId, p)) assigned.add(topicName(topicId) + "-" + p);
            }));
            members.put(memberId, new ClassicMemberState(member.memberEpoch(), assigned));
        });
        return members;
    }

    /**
     * Checks that a consumer group converted to a stable classic group, without a rebalance, gives
     * each classic member the assignment that the member has at its generation: the member's
     * heartbeats return NONE, so it does not get any other.
     */
    private void checkDowngradedMembers(ClassicGroup group) {
        if (!group.isInState(ClassicGroupState.STABLE)) return;
        for (ClassicGroupMember member : group.allMembers()) {
            ClassicMemberState before = lastClassicMembers.get(member.memberId());
            if (before == null || before.epoch() != group.generationId()) continue;
            Set<String> stored = new TreeSet<>();
            if (member.assignment() != null && member.assignment().length > 0) {
                ConsumerProtocol.deserializeAssignment(ByteBuffer.wrap(member.assignment())).partitions().forEach(tp -> {
                    if (cluster.exists(tp.topic(), tp.partition())) stored.add(tp.toString());
                });
            }
            if (stored.equals(before.assigned())) continue;
            String name = drivers.stream().filter(d -> d.consumer.memberId().equals(member.memberId())).map(d -> d.name)
                .findFirst().orElse(shortId(member.memberId()));
            undeliveredDowngradeGeneration = group.generationId();
            violation("downgrade-keeps-undelivered-assignment", name + " has " + before.assigned() + " at generation " +
                before.epoch() + " but the classic group converted from the consumer group stores its target " + stored +
                " at that generation, without a rebalance");
        }
    }

    // The state and generation of the classic group at the last check.
    private String lastClassicGroupState = "";
    // The generation of the classic group at the last check, and when the group moved to it: the
    // completion of a join phase restarts the session timeout of every member, including the
    // static members that did not rejoin.
    private int lastClassicGeneration = -1;
    private long classicGenerationStartMs = -1;
    // The generation of the last assignment of a classic leader, and the partition counts of the
    // subscribed topics in the metadata of the leader then.
    private int classicAssignmentGeneration = -1;
    private Map<String, Integer> classicAssignmentPartitionCounts = Map.of();

    /**
     * Traces the conversions of the group and the members that leave it.
     */
    private void traceGroupChanges() {
        Optional<ConsumerGroup> consumerGroup = coordinator.consumerGroup(GROUP_ID);
        Optional<ClassicGroup> classicGroup = consumerGroup.isPresent() ? Optional.empty() : coordinator.classicGroup(GROUP_ID);
        String type = consumerGroup.isPresent() ? "consumer" : classicGroup.isPresent() ? "classic" : "none";
        if (type.equals("none")) return;
        Set<String> members = consumerGroup.map(g -> (Set<String>) new TreeSet<>(g.members().keySet()))
            .orElseGet(() -> classicGroup.get().allMembers().stream().map(ClassicGroupMember::memberId).collect(Collectors.toCollection(TreeSet::new)));
        if (!type.equals(lastGroupType) && !lastGroupType.equals("none")) {
            trace("the group is now a " + type + " group with " + members.size() + " members");
            count("conversion:to-" + type);
            consumerGroup.ifPresent(this::checkUpgradedMembers);
            consumerGroup.ifPresent(this::checkUpgradedPartitionsExist);
            consumerGroup.ifPresent(this::checkUpgradedTargetAssignment);
            consumerGroup.ifPresent(group -> upgradeAssignmentEpoch = group.assignmentEpoch());
            classicGroup.ifPresent(this::checkDowngradedMembers);
        }
        lastClassicMembers = consumerGroup.map(this::classicMembers).orElse(Map.of());
        for (String memberId : lastMembers) {
            if (!members.contains(memberId)) {
                String name = drivers.stream().filter(d -> d.consumer.memberId().equals(memberId)).map(d -> d.name).findFirst().orElse(memberId);
                trace(name + " is no longer a member of the " + type + " group");
            }
        }
        classicGroup.ifPresent(g -> {
            if (g.generationId() != lastClassicGeneration) {
                lastClassicGeneration = g.generationId();
                classicGenerationStartMs = now();
            }
            lastClassicGroupState = g.currentState() + " at generation " + g.generationId();
        });
        lastGroupType = type;
        lastMembers = members;
    }

    /**
     * Checks that a consumer group converted from a classic group gives its members, and their
     * target assignments, only partitions that exist: the classic assignments name the topics,
     * whose partitions may be fewer than the classic group assigned when they were re-created.
     */
    private void checkUpgradedPartitionsExist(ConsumerGroup group) {
        SortedMap<String, SortedSet<String>> past = partitionsPastPartitionCount(group);
        if (past.isEmpty()) return;
        SortedSet<String> counts = new TreeSet<>();
        past.values().forEach(partitions -> partitions.forEach(partition -> {
            String topic = partition.substring(0, partition.lastIndexOf('-'));
            counts.add(topic + "=" + cluster.partitionCount(topic));
        }));
        violation("upgrade-assigns-missing-partitions", "the consumer group converted from the classic group at epoch " +
            group.groupEpoch() + " gives its members partitions past the partition count of their topic " + counts + ": " + past);
    }

    /**
     * @return The partitions, by member name, of the assignments of the classic group that are
     *         past the partition count of their topic.
     */
    private SortedMap<String, SortedSet<String>> classicAssignmentsPastPartitionCount(ClassicGroup group) {
        SortedMap<String, SortedSet<String>> past = new TreeMap<>();
        for (ClassicGroupMember member : group.allMembers()) {
            Set<TopicPartition> assigned;
            try {
                assigned = decodeClassicAssignment(member.assignment());
            } catch (RuntimeException e) {
                continue;
            }
            for (TopicPartition tp : assigned) {
                int count = cluster.partitionCount(tp.topic());
                if (count > 0 && tp.partition() >= count) {
                    past.computeIfAbsent(memberName(member.memberId()), __ -> new TreeSet<>()).add(tp.toString());
                }
            }
        }
        return past;
    }

    /**
     * @return The partitions, by member name, that the members of the consumer group are assigned,
     *         are revoking or have in their target assignment although they are past the
     *         partition count of their topic.
     */
    private SortedMap<String, SortedSet<String>> partitionsPastPartitionCount(ConsumerGroup group) {
        SortedMap<String, SortedSet<String>> past = new TreeMap<>();
        group.members().forEach((memberId, member) -> {
            Map<Uuid, Set<Integer>> partitions = new HashMap<>();
            member.assignedPartitions().forEach((topicId, epochs) -> partitions.computeIfAbsent(topicId, __ -> new HashSet<>())
                .addAll(epochs.keySet()));
            member.partitionsPendingRevocation().forEach((topicId, epochs) -> partitions.computeIfAbsent(topicId, __ -> new HashSet<>())
                .addAll(epochs.keySet()));
            group.targetAssignment(memberId).partitions().forEach((topicId, topicPartitions) ->
                partitions.computeIfAbsent(topicId, __ -> new HashSet<>()).addAll(topicPartitions));
            partitions.forEach((topicId, topicPartitions) -> cluster.topicName(topicId).ifPresent(topic -> {
                for (int partition : topicPartitions) {
                    if (partition >= cluster.partitionCount(topic)) {
                        past.computeIfAbsent(memberName(memberId), __ -> new TreeSet<>()).add(topic + "-" + partition);
                    }
                }
            }));
        });
        return past;
    }

    /**
     * Checks that a consumer group converted from a classic group computes a new target
     * assignment when the one it took from the classic group leaves subscribed partitions out:
     * the group epoch is above the assignment epoch once the joining member is in.
     */
    private void checkUpgradedTargetAssignment(ConsumerGroup group) {
        if (group.groupEpoch() > group.assignmentEpoch()) return;
        Set<String> subscribed = new TreeSet<>();
        group.members().values().forEach(m -> subscribed.addAll(m.subscribedTopicNames()));
        Set<TopicPartition> assigned = new HashSet<>();
        group.members().keySet().forEach(memberId -> group.targetAssignment(memberId).partitions().forEach((topicId, partitions) ->
            partitions.forEach(p -> assigned.add(new TopicPartition(topicName(topicId), p)))));
        SortedSet<String> missing = new TreeSet<>();
        for (String topic : subscribed) {
            for (int p = 0; p < cluster.partitionCount(topic); p++) {
                if (!assigned.contains(new TopicPartition(topic, p))) missing.add(topic + "-" + p);
            }
        }
        if (!missing.isEmpty()) {
            upgradeIncompleteAssignmentEpoch = group.assignmentEpoch();
            SortedSet<String> added = new TreeSet<>();
            if (classicAssignmentGeneration == group.assignmentEpoch()) {
                for (String partition : missing) {
                    int separator = partition.lastIndexOf('-');
                    String topic = partition.substring(0, separator);
                    if (Integer.parseInt(partition.substring(separator + 1)) >= classicAssignmentPartitionCounts.getOrDefault(topic, 0)) {
                        added.add(partition);
                    }
                }
            }
            violation("upgrade-keeps-incomplete-assignment", "the consumer group converted from the classic group at epoch " +
                group.groupEpoch() + " keeps the target assignment of the classic group, which leaves " + missing + " out, " +
                "and computes no new one; the classic group was " + lastClassicGroupState +
                (added.isEmpty() ? "" : "; the metadata of its last assignment did not have " + added));
        }
    }

    /**
     * Checks that a classic group converted to a consumer group keeps the partitions that its
     * classic members hold, whatever generation their consumers are at: the consumer group gives
     * the others to the members that join, and ignores the owned partitions that the JoinGroup
     * of a member reports beyond its assignment. The conversion drops the partitions that no
     * longer exist, such as those of a topic deleted before it, so the check skips them.
     */
    private void checkUpgradedMembers(ConsumerGroup group) {
        for (Driver d : drivers) {
            if (d.async != null || d.consumer.isClosed() || !group.members().containsKey(d.consumer.memberId())) continue;
            ConsumerGroupMember member = group.members().get(d.consumer.memberId());
            Set<TopicPartition> dropped = new TreeSet<>(Comparator.comparing(TopicPartition::toString));
            for (TopicPartition tp : d.consumer.assignedPartitions()) {
                if (!cluster.exists(tp.topic(), tp.partition())) continue;
                if (!ownsByName(member, tp.topic(), tp.partition())) dropped.add(tp);
            }
            if (!dropped.isEmpty()) {
                violation("upgrade-drops-owned-partitions", d.name + " holds " + dropped + " at generation " +
                    d.consumer.memberEpoch() + " " + d.consumer.stateName() + " but the consumer group created from the classic group " +
                    "assigns it " + describe(member.assignedPartitions()));
            }
        }
    }

    // The group epoch, or the generation of the classic group, at the last check, and when it changed.
    private String lastGroupEpoch = "none";
    private long lastGroupChangeMs = -1;
    /** The time that a group that changed at the end of the settle time gets to converge. */
    private static final long LATE_GROUP_CHANGE_MS = 10_000;

    private void check() {
        if (coordinatorFailedByKnownLoadError && coordinator.status() == HeartbeatSimCoordinator.Status.ACTIVE) {
            coordinatorFailedByKnownLoadError = false;
        }
        if (classicInUse()) traceGroupChanges();
        Optional<ConsumerGroup> groupOpt = coordinator.consumerGroup(GROUP_ID);
        String groupEpoch = groupOpt.map(g -> "consumer " + g.groupEpoch())
            .orElseGet(() -> coordinator.classicGroup(GROUP_ID).map(g -> "classic " + g.generationId()).orElse("none"));
        if (!groupEpoch.equals(lastGroupEpoch)) {
            lastGroupEpoch = groupEpoch;
            lastGroupChangeMs = time.milliseconds();
        }
        if (groupOpt.isEmpty()) {
            coordinator.classicGroup(GROUP_ID).ifPresent(this::checkClassicGroup);
            return;
        }
        ConsumerGroup group = groupOpt.get();
        traceAssignorSwitch(group);
        checkTargetSubscriptions(group);
        checkPartitionEpochs(group);
        checkHeldPartitions(group);
        checkRecreatedPartitionsHeldByName(group);
        checkOwnership(group, "double-assignment", d -> d.consumer.assignedPartitions());
        checkOwnership(group, "double-callback-ownership", d -> d.consumer.ownedByCallbacks());
    }

    private String lastPreferredAssignor;

    /**
     * Traces the changes of the assignor of the consumer group: the assignor that most members
     * prefer, or the default one if none has a preference.
     */
    private void traceAssignorSwitch(ConsumerGroup group) {
        String assignor = group.preferredServerAssignor().orElse(params.assignor);
        if (lastPreferredAssignor != null && !assignor.equals(lastPreferredAssignor)) {
            count("assignor-switch:" + lastPreferredAssignor + "-to-" + assignor);
            trace("the consumer group switches from the " + lastPreferredAssignor + " assignor to the " + assignor + " assignor");
        }
        lastPreferredAssignor = assignor;
    }

    /**
     * A classic consumer is in good standing in a classic group if the group knows its member
     * id and its generation is the one of the group.
     */
    private static boolean inGoodStanding(SimGroupConsumer consumer, ClassicGroup group) {
        if (consumer.isClosed() || consumer.memberEpoch() <= 0 || consumer.memberId().isEmpty()) return false;
        return group.hasMember(consumer.memberId()) && consumer.memberEpoch() == group.generationId();
    }

    /**
     * Checks that no partition is held by two consumers in good standing in a classic group. The
     * assignment of a generation is computed by the leader from the partitions that the members
     * own when they join, so a partition moves only once its owner has released it.
     */
    // The classic group's counts of supported protocols drifted from its members' protocols.
    private boolean protocolCountsDrifted;

    /**
     * Checks that the classic group counts, for each protocol, the members that support it: it
     * accepts a member only if every member supports one of its protocols.
     */
    private void checkProtocolCounts(ClassicGroup group) {
        Map<String, Integer> expected = new TreeMap<>();
        group.allMembers().forEach(member -> ClassicGroupMember.plainProtocolSet(member.supportedProtocols())
            .forEach(protocol -> expected.merge(protocol, 1, Integer::sum)));
        Map<String, Integer> actual = new TreeMap<>();
        group.supportedProtocols().forEach((protocol, count) -> {
            if (count != 0) actual.put(protocol, count);
        });
        if (!expected.equals(actual) && !protocolCountsDrifted) {
            protocolCountsDrifted = true;
            violation("classic-protocol-counts", "the classic group in " + group.currentState() + " at generation " +
                group.generationId() + " counts " + actual + " supported protocols but its members support " + expected);
        }
    }

    private void checkClassicGroup(ClassicGroup group) {
        checkProtocolCounts(group);
        for (String kind : List.of("double-assignment", "double-callback-ownership")) {
            Map<TopicPartition, List<String>> owners = new TreeMap<>(Comparator.comparing(TopicPartition::toString));
            for (Driver d : drivers) {
                if (!inGoodStanding(d.consumer, group)) continue;
                Set<TopicPartition> held = kind.equals("double-assignment") ? d.consumer.assignedPartitions() : d.consumer.ownedByCallbacks();
                for (TopicPartition tp : held) owners.computeIfAbsent(tp, __ -> new ArrayList<>()).add(d.name);
            }
            owners.forEach((tp, names) -> {
                if (names.size() > 1) {
                    StringBuilder detail = new StringBuilder(tp + " owned by " + names + " in the classic group at generation " +
                        group.generationId() + " " + group.currentState() + ":");
                    for (Driver d : drivers) {
                        if (names.contains(d.name)) detail.append(" ").append(d.consumer);
                    }
                    violation(kind, detail.toString());
                }
            });
        }
    }

    /**
     * Checks that, once the target assignment is computed for the group epoch, it gives each
     * member partitions of the topics that the member subscribes to, by name or by a resolved
     * regex. The partitions of deleted topics and the members of unresolved regexes are left out.
     */
    private void checkTargetSubscriptions(ConsumerGroup group) {
        if (group.groupEpoch() != group.assignmentEpoch()) return;
        for (ConsumerGroupMember member : group.members().values()) {
            Set<String> subscribed = new TreeSet<>(member.subscribedTopicNames());
            String regex = member.subscribedTopicRegex();
            if (regex != null && !regex.isEmpty()) {
                Optional<ResolvedRegularExpression> resolved = group.resolvedRegularExpression(regex);
                if (resolved.isEmpty()) continue;
                subscribed.addAll(resolved.get().topics());
            }
            SortedSet<String> outside = new TreeSet<>();
            for (Uuid topicId : group.targetAssignment(member.memberId()).partitions().keySet()) {
                Optional<String> topic = cluster.topicName(topicId);
                if (topic.isPresent() && !subscribed.contains(topic.get())) outside.add(topic.get());
            }
            if (outside.isEmpty()) continue;
            String name = drivers.stream().filter(d -> d.consumer.memberId().equals(member.memberId())).map(d -> d.name)
                .findFirst().orElse(member.memberId());
            String detail = name + " has " + outside + " in its target assignment at epoch " + group.assignmentEpoch() +
                " but subscribes to " + member.subscribedTopicNames() + (regex == null || regex.isEmpty() ? "" : " and '" + regex + "'");
            RegexChange change = regexChanges.get(member.memberId());
            if (staleSubscriptionTypeAssignmentEpoch == group.assignmentEpoch()) {
                count("explained:target-not-subscribed:stale-subscription-type");
            } else if (classicAssignedOutsideSubscription.contains(member.memberId())) {
                // A consumer group created from the classic group keeps the assignment of the leader.
                count("explained:target-not-subscribed:classic-assignment-not-subscribed");
            } else if (upgradeAssignmentEpoch == group.assignmentEpoch() && upgradeIncompleteAssignmentEpoch == upgradeAssignmentEpoch) {
                // The conversion is already reported for the partitions that its target leaves out.
                count("explained:target-not-subscribed:upgrade-keeps-incomplete-assignment");
            } else if (upgradeAssignmentEpoch == group.assignmentEpoch()) {
                violation("upgrade-keeps-stale-target", detail + "; the consumer group created from the classic group at epoch " +
                    upgradeAssignmentEpoch + " took the subscriptions of the last JoinGroup requests and the assignment of the last " +
                    "generation, and a classic member that joins again with the same subscription does not bump the group epoch");
            } else if (change != null && change.assignmentEpoch() == group.assignmentEpoch() &&
                outside.stream().allMatch(topic -> Pattern.compile(change.previousRegex()).matcher(topic).matches())) {
                violation("regex-change-keeps-target", detail + "; the member changed its regex from '" + change.previousRegex() +
                    "' at assignment epoch " + change.assignmentEpoch() + " and the resolution of the new one did not bump the group epoch");
            } else {
                violation("target-not-subscribed", detail);
            }
        }
    }

    /**
     * Checks that the partition epochs of the coordinator match the assignments of the members.
     */
    private void checkPartitionEpochs(ConsumerGroup group) {
        Map<TopicIdPartition, String> serverOwners = new HashMap<>();
        for (ConsumerGroupMember member : group.members().values()) {
            for (Map<Uuid, Map<Integer, Integer>> partitions : List.of(member.assignedPartitions(), member.partitionsPendingRevocation())) {
                partitions.forEach((topicId, epochs) -> epochs.keySet().forEach(partition -> {
                    TopicIdPartition tp = new TopicIdPartition(topicId, partition, topicName(topicId));
                    String previous = serverOwners.put(tp, member.memberId());
                    if (previous != null && !previous.equals(member.memberId())) {
                        violation("coordinator-double-assignment", tp + " assigned to " + previous + " and " + member.memberId());
                    }
                    int partitionEpoch = group.currentPartitionEpoch(topicId, partition);
                    if (partitionEpoch != member.memberEpoch()) {
                        violation("partition-epoch", tp + " of member " + member.memberId() + " at epoch " +
                            member.memberEpoch() + " has partition epoch " + partitionEpoch);
                    }
                }));
            }
        }
        // The partitions of the deleted topics keep their epochs while members own them.
        for (Uuid topicId : cluster.allTopicIds()) {
            String topic = topicName(topicId);
            for (int p = 0; p < cluster.maxPartitionCount(topicId); p++) {
                int partitionEpoch = group.currentPartitionEpoch(topicId, p);
                if (partitionEpoch != -1 && !serverOwners.containsKey(new TopicIdPartition(topicId, p, topic))) {
                    violation("partition-epoch", topic + "-" + p + " has partition epoch " + partitionEpoch + " but no owner");
                }
            }
        }

    }

    // The partitions of topics created again that were reported, each with the classic consumer
    // that holds the partition of the same name from the deleted topic.
    private final Set<String> reportedRecreatedHeldByName = new HashSet<>();

    /**
     * Checks that the coordinator does not give the partition of a topic created again to a
     * member while a classic consumer in good standing holds the partition of the same name,
     * which its member owns from the deleted topic: the consumer knows partitions by name only.
     */
    private void checkRecreatedPartitionsHeldByName(ConsumerGroup group) {
        for (Driver d : drivers) {
            if (d.async != null || !inGoodStanding(d.consumer, group)) continue;
            ConsumerGroupMember member = group.members().get(d.consumer.memberId());
            for (TopicPartition tp : d.consumer.assignedPartitions()) {
                Optional<Uuid> current = cluster.topicId(tp.topic());
                if (current.isEmpty() || owns(member, current.get(), tp.partition())) continue;
                Optional<Uuid> deleted = cluster.idsOf(tp.topic()).stream()
                    .filter(id -> !id.equals(current.get()) && owns(member, id, tp.partition())).findFirst();
                if (deleted.isEmpty()) continue;
                for (ConsumerGroupMember other : group.members().values()) {
                    if (other.memberId().equals(member.memberId()) || !owns(other, current.get(), tp.partition())) continue;
                    if (!reportedRecreatedHeldByName.add(current.get() + "-" + tp.partition() + ":" + d.name)) continue;
                    violation("recreated-partition-held-by-name", tp + " of the topic created again (" +
                        HeartbeatSimCluster.shortId(current.get()) + ") is assigned to " + memberName(other.memberId()) +
                        " while the classic consumer " + d.name + " holds " + tp + " of the deleted topic (" +
                        HeartbeatSimCluster.shortId(deleted.get()) + "), which its member at epoch " + member.memberEpoch() +
                        " still owns");
                }
            }
        }
    }

    /**
     * Checks that a consumer in good standing only holds partitions that the coordinator
     * assigns to it or that it is revoking.
     */
    private void checkHeldPartitions(ConsumerGroup group) {
        for (Driver d : drivers) {
            if (!inGoodStanding(d.consumer, group)) continue;
            ConsumerGroupMember member = group.members().get(d.consumer.memberId());
            Set<TopicPartition> held = new TreeSet<>(Comparator.comparing(TopicPartition::toString));
            held.addAll(d.consumer.assignedPartitions());
            held.addAll(d.consumer.ownedByCallbacks());
            for (TopicPartition tp : held) {
                if (!ownsByName(member, tp.topic(), tp.partition())) {
                    if (!cluster.exists(tp.topic(), tp.partition())) {
                        // The coordinator forgets the partitions of a deleted topic, which no other
                        // consumer can hold.
                        count("explained:held-deleted-partition");
                        continue;
                    }
                    if (d.releasedWhileTargeted.contains(tp)) {
                        violation("released-while-held", tp + " released from " + d.name + " while in its target assignment, " +
                            "then assigned by the client: " + d.consumer);
                    }
                    if (d.async != null && d.async.partitionsKeptAfterFailedAssignCallback().contains(tp)) {
                        violation("failed-assign-callback-keeps-partitions", tp + " held by " + d.name + " but not by its member: its " +
                            "onPartitionsAssigned threw after the reconciliation assigned it in the subscription state, and the failed " +
                            "reconciliation keeps it assigned there but not in the current assignment of the member");
                    }
                    violation("held-not-assigned", tp + " held by " + d.consumer + " but the coordinator has epoch " +
                        member.memberEpoch() + "/" + member.previousMemberEpoch() + " " + member.state() + " assigned " +
                        describe(member.assignedPartitions()) + " pending revocation " + describe(member.partitionsPendingRevocation()));
                }
            }
        }
    }

    /**
     * Checks that no partition is held by two consumers in good standing.
     */
    private void checkOwnership(ConsumerGroup group, String kind, Function<Driver, Set<TopicPartition>> held) {
        Map<TopicIdPartition, List<String>> owners = new TreeMap<>(Comparator.comparing(TopicIdPartition::toString));
        for (Driver d : drivers) {
            if (!inGoodStanding(d.consumer, group)) continue;
            ConsumerGroupMember member = group.members().get(d.consumer.memberId());
            for (TopicPartition tp : held.apply(d)) {
                owners.computeIfAbsent(topicIdPartition(d, member, tp), __ -> new ArrayList<>()).add(d.name);
            }
        }
        owners.forEach((tp, names) -> {
            if (names.size() > 1) {
                StringBuilder detail = new StringBuilder(tp.topicPartition() + " owned by " + names + ":");
                for (Driver d : drivers) {
                    if (names.contains(d.name)) {
                        ConsumerGroupMember member = group.members().get(d.consumer.memberId());
                        detail.append(" ").append(d.consumer).append(" server=").append(member == null ? "none" :
                            "epoch " + member.memberEpoch() + "/" + member.previousMemberEpoch() + " " + member.state());
                    }
                }
                violation(kind, detail.toString());
            }
        });
    }

    /**
     * @return The partition that the consumer holds under the name: after a topic was created
     *         again with the same name, the partition of the topic id that the client reconciled,
     *         or else that its member owns, or else of the latest topic with the name.
     */
    private TopicIdPartition topicIdPartition(Driver d, ConsumerGroupMember member, TopicPartition tp) {
        List<Uuid> ids = cluster.idsOf(tp.topic());
        if (ids.size() > 1) {
            if (d.async != null) {
                for (Map.Entry<Uuid, SortedSet<Integer>> entry : d.async.currentAssignment().entrySet()) {
                    if (ids.contains(entry.getKey()) && entry.getValue().contains(tp.partition())) {
                        return new TopicIdPartition(entry.getKey(), tp);
                    }
                }
            }
            for (Uuid id : ids) {
                if (owns(member, id, tp.partition())) return new TopicIdPartition(id, tp);
            }
        }
        return new TopicIdPartition(ids.isEmpty() ? Uuid.ZERO_UUID : ids.get(ids.size() - 1), tp);
    }

    /**
     * @param sessionRestartedAtMs When the group last restarted the session timeout of its members
     *                             without hearing from them, or -1.
     * @return True if the member is the one of a classic consumer that stopped on an error less
     *         than the member's session timeout before now, counted from its stop or from the
     *         later restart of its session timeout: the group keeps it until its session times out.
     */
    private boolean stoppedWithinSessionTimeout(String memberId, int sessionTimeoutMs, long sessionRestartedAtMs) {
        Optional<Driver> stopped = drivers.stream().filter(d -> d.stoppedAtMs >= 0 &&
            now() - Math.max(d.stoppedAtMs, sessionRestartedAtMs) < sessionTimeoutMs &&
            (d.memberIdsGiven.contains(memberId) || d.consumer.memberId().equals(memberId))).findFirst();
        stopped.ifPresent(d -> count(now() - d.stoppedAtMs < sessionTimeoutMs ?
            "explained:convergence:stopped-within-session-timeout" :
            "explained:convergence:session-restarted-by-join-completion"));
        return stopped.isPresent();
    }

    /**
     * After the chaos phase and the settle time, every running consumer is stable with the
     * target assignment and every partition of a subscribed topic is assigned.
     */
    private void checkConvergence() {
        Optional<ConsumerGroup> groupOpt = coordinator.consumerGroup(GROUP_ID);
        List<Driver> running = drivers.stream()
            .filter(d -> !d.consumer.isClosed() && d.subscribed() && !d.consumer.isFatal())
            .filter(d -> {
                // A consumer whose application did not poll within the poll interval, e.g. in a
                // commitSync that retries until its timeout, left the group until it polls again.
                if (d.async == null || !d.consumer.stateName().equals("STALE")) return true;
                count("explained:convergence:poll-timer-expired");
                return false;
            })
            .toList();
        if (groupOpt.isEmpty()) {
            Optional<ClassicGroup> classicGroup = coordinator.classicGroup(GROUP_ID);
            if (classicGroup.isPresent()) {
                checkClassicConvergence(classicGroup.get(), running);
            } else if (!running.isEmpty()) {
                violation("convergence", "no group at the end");
            }
            return;
        }
        ConsumerGroup group = groupOpt.get();
        Set<String> expectedMembers = running.stream().map(d -> d.consumer.memberId()).collect(Collectors.toSet());
        Set<String> actualMembers = new TreeSet<>(group.members().keySet());
        group.members().forEach((memberId, member) -> {
            if (!expectedMembers.contains(memberId) && member.classicMemberMetadata().isPresent() &&
                stoppedWithinSessionTimeout(memberId, member.classicMemberMetadata().get().sessionTimeoutMs(), -1)) {
                actualMembers.remove(memberId);
            }
        });
        if (!actualMembers.equals(new TreeSet<>(expectedMembers))) {
            violation("convergence", "members " + actualMembers + " but running consumers " + new TreeSet<>(expectedMembers));
        }
        if (group.groupEpoch() != group.assignmentEpoch()) {
            violation("convergence", "group epoch " + group.groupEpoch() + " but assignment epoch " + group.assignmentEpoch());
        }
        Set<TopicPartition> assigned = new HashSet<>();
        for (Driver d : running) {
            ConsumerGroupMember member = group.members().get(d.consumer.memberId());
            if (member != null) assigned.addAll(checkConverged(d, member, group));
        }
        Set<String> subscribed = new TreeSet<>();
        running.forEach(d -> subscribed.addAll(d.subscribedTopics()));
        boolean traced = false;
        for (String topic : subscribed) {
            for (int p = 0; p < cluster.partitionCount(topic); p++) {
                if (!assigned.contains(new TopicPartition(topic, p))) {
                    if (!traced) {
                        traced = true;
                        trace("group epoch " + group.groupEpoch() + ", assignment epoch " + group.assignmentEpoch() + ", " +
                            group.subscriptionType() + ", subscribed " + group.subscribedTopicNames().keySet());
                        group.members().forEach((id, m) -> trace("  member " + id + " epoch " + m.memberEpoch() + " " + m.state() +
                            " subscribed " + m.subscribedTopicNames() + " regex " + m.subscribedTopicRegex() + " assigned " +
                            describe(m.assignedPartitions()) + " target " + group.targetAssignment(id).partitions()));
                    }
                    violation("convergence", topic + "-" + p + " is not assigned");
                }
            }
        }
    }

    /**
     * Checks that the consumer and its member are stable at the group epoch, and that the
     * consumer and its callbacks hold the target assignment of the member.
     *
     * @return The target assignment of the member.
     */
    private Set<TopicPartition> checkConverged(Driver d, ConsumerGroupMember member, ConsumerGroup group) {
        SimGroupConsumer consumer = d.consumer;
        Assignment target = group.targetAssignment(member.memberId());
        Set<TopicPartition> targetPartitions = new TreeSet<>(Comparator.comparing(TopicPartition::toString));
        target.partitions().forEach((topicId, partitions) ->
            partitions.forEach(p -> targetPartitions.add(new TopicPartition(topicName(topicId), p))));
        Set<TopicPartition> clientPartitions = new TreeSet<>(Comparator.comparing(TopicPartition::toString));
        clientPartitions.addAll(consumer.assignedPartitions());
        Set<TopicPartition> callbackPartitions = new TreeSet<>(Comparator.comparing(TopicPartition::toString));
        callbackPartitions.addAll(consumer.ownedByCallbacks());
        boolean stable = consumer.isStable() &&
            member.state() == org.apache.kafka.coordinator.group.modern.MemberState.STABLE &&
            consumer.memberEpoch() == member.memberEpoch() && member.memberEpoch() == group.groupEpoch();
        if (stable && clientPartitions.equals(targetPartitions)) checkPositions(d);
        if (!stable || !clientPartitions.equals(targetPartitions) || !callbackPartitions.equals(targetPartitions)) {
            violation("convergence", d.name + " client " + consumer.stateName() + " epoch " + consumer.memberEpoch() + " " +
                clientPartitions + " callbacks " + callbackPartitions + "; server " + member.state() + " epoch " +
                member.memberEpoch() + " target " + targetPartitions + " group epoch " + group.groupEpoch() +
                " (member subscribed to " + member.subscribedTopicNames() +
                (member.subscribedTopicRegex() == null || member.subscribedTopicRegex().isEmpty() ? "" : " and '" + member.subscribedTopicRegex() + "'") +
                ", group " + group.subscriptionType() + " " + new TreeMap<>(group.resolvedRegularExpressions()) + ")");
        }
        return targetPartitions;
    }

    /**
     * Checks that a consumer that holds its assignment after the settle time has a fetch position
     * for every partition: it found the leader of the partition and initialized its position from
     * the committed offset or the reset policy.
     */
    private void checkPositions(Driver d) {
        Set<TopicPartition> noPosition = d.consumer.partitionsWithoutPosition();
        if (noPosition.isEmpty()) return;
        StringBuilder detail = new StringBuilder(d.name + " holds " + noPosition + " without a fetch position" +
            (d.consumer.metadataStalled() ? " (its metadata is stalled)" : "") + ":");
        for (TopicPartition tp : noPosition) {
            Optional<Uuid> topicId = cluster.topicId(tp.topic());
            detail.append(" ").append(tp).append(" client {").append(d.consumer.describeMetadata(tp)).append("} broker {topicId=")
                .append(topicId.map(Uuid::toString).orElse("none"));
            topicId.flatMap(id -> cluster.leaderAndEpoch(id, tp.partition()))
                .ifPresent(le -> detail.append(" leader=").append(le[0]).append(" epoch=").append(le[1]));
            detail.append("} ids of the name ").append(cluster.idsOf(tp.topic()).stream().map(HeartbeatSimCluster::shortId).toList());
        }
        // Metadata#updateLatestMetadata keeps the last seen leader epochs of the partitions that a
        // response of the new topic id does not list: a partition added later starts at a lower
        // epoch, which the client takes as stale, and it never learns its leader.
        boolean staleEpoch = noPosition.stream().allMatch(tp -> staleEpochAfterRecreation(d, tp));
        violation(staleEpoch ? "stale-epoch-after-recreation" : "no-position", detail.toString());
    }

    /**
     * @return The known issue that keeps out of the group every running consumer that subscribes
     *         to the topic, if any: their partitions have no member to take them.
     */
    private Optional<String> keptOut(String topic, List<Driver> running, Predicate<String> isMember) {
        Optional<String> issue = Optional.empty();
        for (Driver d : running) {
            if (!d.subscribedTopics().contains(topic)) continue;
            if (isMember.test(d.consumer.memberId())) return Optional.empty();
            issue = KEPT_OUT_ISSUES.stream().filter(i -> issuesByConsumer.getOrDefault(d.name, Set.of()).contains(i)).findFirst();
            if (issue.isEmpty()) return Optional.empty();
        }
        return issue;
    }

    /** The known issues that make a group reject every JoinGroup of a consumer. */
    private static final List<String> KEPT_OUT_ISSUES = List.of("join-rejected-after-load");

    /**
     * @return True if the partition is one that its topic got since the leader computed the
     *         assignment of the generation: the leader's metadata then had fewer partitions.
     */
    private boolean grownSinceClassicAssignment(TopicPartition tp, int generation) {
        Integer countThen = classicAssignmentPartitionCounts.get(tp.topic());
        return classicAssignmentGeneration == generation && countThen != null && tp.partition() >= countThen;
    }

    /**
     * @return The kind of the issue that hides its leadership from the consumer that leads the
     *         generation of the classic group, if any: a static leader that rejoined with a
     *         JoinGroup below v9 was told the previous leader id, or the consumer forgot the
     *         leadership that its JoinGroup response gave it. Only the leader rejoins when the
     *         metadata of the subscribed topics changes (ConsumerCoordinator#rejoinNeededOrPending).
     */
    private Optional<String> unawareLeader(Driver leader, ClassicGroup group) {
        if (!(leader.consumer instanceof SimClassicConsumer consumer) || !consumer.isStable() ||
            consumer.memberEpoch() != group.generationId() || consumer.isGroupLeader()) {
            return Optional.empty();
        }
        if (leader.leaderGeneration != group.generationId()) return Optional.empty();
        if (leader.toldLeader) return Optional.of("leader-forgets-leadership");
        return leader.instanceId != null ? Optional.of("static-leader-unaware-before-v9") : Optional.empty();
    }

    /**
     * @return True if the client takes the partition of a re-created topic as stale: its leader
     *         epoch is below the last one that the client saw for the name, so the client never
     *         learns its leader.
     */
    private boolean staleEpochAfterRecreation(Driver d, TopicPartition tp) {
        Optional<Uuid> topicId = cluster.topicId(tp.topic());
        Optional<int[]> leaderAndEpoch = topicId.flatMap(id -> cluster.leaderAndEpoch(id, tp.partition()));
        Optional<Integer> seen = d.consumer.lastSeenLeaderEpoch(tp);
        return !d.consumer.leaderKnown(tp) && cluster.idsOf(tp.topic()).size() > 1 && leaderAndEpoch.isPresent() &&
            seen.isPresent() && seen.get() > leaderAndEpoch.get()[1];
    }

    /**
     * Checks that the consumer is stable at the generation of the classic group and holds the
     * assignment of its member.
     *
     * @return The assignment of the member.
     */
    private Set<TopicPartition> checkClassicMemberConverged(Driver d, ClassicGroup group) {
        ClassicGroupMember member = group.member(d.consumer.memberId());
        Set<TopicPartition> memberPartitions = new TreeSet<>(Comparator.comparing(TopicPartition::toString));
        memberPartitions.addAll(decodeClassicAssignment(member.assignment()));
        Set<TopicPartition> clientPartitions = new TreeSet<>(Comparator.comparing(TopicPartition::toString));
        clientPartitions.addAll(d.consumer.assignedPartitions());
        Set<TopicPartition> callbackPartitions = new TreeSet<>(Comparator.comparing(TopicPartition::toString));
        callbackPartitions.addAll(d.consumer.ownedByCallbacks());
        boolean stable = d.consumer.isStable() && d.consumer.memberEpoch() == group.generationId();
        if (stable && clientPartitions.equals(memberPartitions)) checkPositions(d);
        if (!stable || !clientPartitions.equals(memberPartitions) || !callbackPartitions.equals(memberPartitions)) {
            violation("convergence", d.name + " client " + d.consumer.stateName() + " generation " + d.consumer.memberEpoch() +
                " " + clientPartitions + " callbacks " + callbackPartitions + "; classic group generation " +
                group.generationId() + " assignment " + memberPartitions);
        }
        return memberPartitions;
    }

    /**
     * After the chaos phase and the settle time, a classic group is stable at a generation that
     * every running consumer has, and every consumer holds the assignment of its member, which
     * together cover the subscribed partitions once.
     */
    private void checkClassicConvergence(ClassicGroup group, List<Driver> running) {
        Set<String> expectedMembers = new TreeSet<>(running.stream().map(d -> d.consumer.memberId()).toList());
        Set<String> actualMembers = new TreeSet<>(group.allMembers().stream().map(ClassicGroupMember::memberId).toList());
        // The members of stopped consumers that the group keeps until their session times out.
        List<ClassicGroupMember> keptStopped = new ArrayList<>();
        for (ClassicGroupMember member : group.allMembers()) {
            // The completion of the join phase restarts the session timeout of every member
            // (GroupMetadataManager#completeClassicGroupJoin), and keeps the static members
            // that did not rejoin.
            if (!expectedMembers.contains(member.memberId()) &&
                stoppedWithinSessionTimeout(member.memberId(), member.sessionTimeoutMs(), classicGenerationStartMs)) {
                actualMembers.remove(member.memberId());
                keptStopped.add(member);
            }
        }
        if (!actualMembers.equals(expectedMembers)) {
            violation("convergence", "classic group members " + actualMembers + " but running consumers " + expectedMembers);
        }
        if (!running.isEmpty() && !group.isInState(ClassicGroupState.STABLE)) {
            violation("convergence", "classic group " + group.currentState() + " at generation " + group.generationId());
        }
        Map<TopicPartition, String> assigned = new HashMap<>();
        for (Driver d : running) {
            if (!group.hasMember(d.consumer.memberId())) continue;
            for (TopicPartition tp : checkClassicMemberConverged(d, group)) {
                String previous = assigned.put(tp, d.name);
                if (previous != null) violation("convergence", tp + " assigned to " + previous + " and " + d.name + " in the classic group");
            }
        }
        // The leader assigns partitions to the members of stopped consumers that the group keeps;
        // they move once the group removes those members.
        for (ClassicGroupMember member : keptStopped) {
            for (TopicPartition tp : decodeClassicAssignment(member.assignment())) {
                if (assigned.putIfAbsent(tp, member.memberId()) == null) count("explained:convergence:assigned-to-stopped-member");
            }
        }
        Set<String> subscribed = new TreeSet<>();
        running.forEach(d -> subscribed.addAll(d.subscribedTopics()));
        Optional<Driver> leader = running.stream().filter(d -> group.isLeader(d.consumer.memberId())).findFirst();
        Optional<String> leaderIssue = leader.flatMap(l -> unawareLeader(l, group));
        for (String topic : subscribed) {
            for (int p = 0; p < cluster.partitionCount(topic); p++) {
                TopicPartition tp = new TopicPartition(topic, p);
                if (assigned.containsKey(tp)) continue;
                if (leader.isPresent() && staleEpochAfterRecreation(leader.get(), tp)) {
                    // The leader assigns the partitions of its metadata.
                    violation("stale-epoch-after-recreation", tp + " is not assigned in the classic group: the leader " +
                        leader.get().name + " never learned it {" + leader.get().consumer.describeMetadata(tp) + "}");
                } else if (keptOut(topic, running, group::hasMember).isPresent()) {
                    violation(keptOut(topic, running, group::hasMember).get(), tp + " is not assigned in the classic group: " +
                        "the group rejects the JoinGroup requests of every consumer that subscribes to " + topic);
                } else if (leaderIssue.isPresent() && grownSinceClassicAssignment(tp, group.generationId())) {
                    // Only the leader rebalances the group for the topics that changed.
                    violation(leaderIssue.get(), tp + " is not assigned in the classic group: its leader " + leader.get().name +
                        " does not know that it leads generation " + group.generationId() + ", " + (leader.get().toldLeader ?
                        "as its JoinGroup response said, its client does not consider itself the leader" :
                        "its JoinGroup response named the previous leader"));
                } else {
                    violation("convergence", tp + " is not assigned in the classic group");
                }
            }
        }
    }
}
