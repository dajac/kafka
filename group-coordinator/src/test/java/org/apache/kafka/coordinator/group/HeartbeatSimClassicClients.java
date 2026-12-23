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

import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.clients.consumer.RoundRobinAssignor;
import org.apache.kafka.clients.consumer.StickyAssignor;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.protocol.ApiKeys;

import java.nio.ByteBuffer;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

/**
 * The classic consumers of the heartbeat simulation beyond the Java consumer of the current
 * release: the settings that each consumer draws (timeouts, and the request versions of older
 * clients) and the assignors that the Java client does not ship.
 */
final class HeartbeatSimClassicClients {

    private HeartbeatSimClassicClients() { }

    /**
     * @return The class of the assignor of the given protocol name.
     */
    static String assignorClass(String name) {
        return switch (name) {
            case "range" -> RangeAssignor.class.getName();
            case "cooperative-sticky" -> CooperativeStickyAssignor.class.getName();
            case "roundrobin" -> RoundRobinAssignor.class.getName();
            case "sticky" -> StickyAssignor.class.getName();
            case UserDataAssignor.NAME -> UserDataAssignor.class.getName();
            case PartialAssignor.NAME -> PartialAssignor.class.getName();
            default -> throw new IllegalArgumentException("Unknown assignor " + name);
        };
    }

    /**
     * The settings of a classic consumer: its session timeout, heartbeat interval and rebalance
     * timeout (max.poll.interval.ms), and the highest version of each group request that it
     * sends, as an older client caps them ({@code client} names the client).
     */
    record ClassicConfig(int sessionTimeoutMs, int heartbeatIntervalMs, int maxPollIntervalMs, String client,
                         Map<ApiKeys, Short> maxVersions) {
        static ClassicConfig defaults(HeartbeatSimulation.Params params) {
            return new ClassicConfig(params.sessionTimeoutMs, params.heartbeatIntervalMs, params.maxPollIntervalMs, "latest", Map.of());
        }

        ClassicConfig withMaxVersions(String client, Map<ApiKeys, Short> maxVersions) {
            return new ClassicConfig(sessionTimeoutMs, heartbeatIntervalMs, maxPollIntervalMs, client, maxVersions);
        }

        ClassicConfig withSessionTimeoutMs(int sessionTimeoutMs) {
            return new ClassicConfig(sessionTimeoutMs, Math.min(heartbeatIntervalMs, sessionTimeoutMs / 3), maxPollIntervalMs, client, maxVersions);
        }

        ClassicConfig withMaxPollIntervalMs(int maxPollIntervalMs) {
            return new ClassicConfig(sessionTimeoutMs, heartbeatIntervalMs, maxPollIntervalMs, client, maxVersions);
        }

        @Override
        public String toString() {
            return "session=" + sessionTimeoutMs + " hb=" + heartbeatIntervalMs + " maxPoll=" + maxPollIntervalMs +
                (maxVersions.isEmpty() ? "" : " client=" + client + " versions=" + maxVersionsString(maxVersions));
        }
    }

    private static String maxVersionsString(Map<ApiKeys, Short> maxVersions) {
        StringBuilder out = new StringBuilder();
        for (ApiKeys key : GROUP_REQUESTS) {
            Short version = maxVersions.get(key);
            if (version != null) out.append(out.length() == 0 ? "" : ",").append(key.name.replace("Group", "").replace("Offset", "")).append(version);
        }
        return out.toString();
    }

    /** The group requests whose versions a classic consumer caps. */
    static final List<ApiKeys> GROUP_REQUESTS = List.of(
        ApiKeys.JOIN_GROUP, ApiKeys.SYNC_GROUP, ApiKeys.HEARTBEAT, ApiKeys.LEAVE_GROUP, ApiKeys.OFFSET_COMMIT);

    /**
     * Older clients and the highest versions of their JoinGroup, SyncGroup, Heartbeat, LeaveGroup
     * and OffsetCommit requests: Java clients by release (KIP-394 added MEMBER_ID_REQUIRED in
     * JoinGroup v4, KIP-345 static membership in JoinGroup v5, SyncGroup v3, Heartbeat v3 and
     * OffsetCommit v7, LeaveGroup v3 batches, KIP-559 the protocol type and name in SyncGroup v5),
     * and a librdkafka-like client.
     */
    private record OldClient(String name, int join, int sync, int heartbeat, int leave, int commit) {
        Map<ApiKeys, Short> maxVersions() {
            Map<ApiKeys, Short> versions = new EnumMap<>(ApiKeys.class);
            versions.put(ApiKeys.JOIN_GROUP, (short) join);
            versions.put(ApiKeys.SYNC_GROUP, (short) sync);
            versions.put(ApiKeys.HEARTBEAT, (short) heartbeat);
            versions.put(ApiKeys.LEAVE_GROUP, (short) leave);
            versions.put(ApiKeys.OFFSET_COMMIT, (short) commit);
            return versions;
        }
    }

    private static final List<OldClient> OLD_CLIENTS = List.of(
        new OldClient("java-0.10.0", 0, 0, 0, 0, 2),
        new OldClient("java-0.10.1", 1, 0, 0, 0, 2),
        new OldClient("java-0.11", 2, 1, 1, 1, 3),
        new OldClient("java-2.0", 3, 2, 2, 2, 4),
        new OldClient("java-2.2", 4, 2, 2, 2, 6),
        new OldClient("java-2.3", 5, 3, 3, 2, 7),
        new OldClient("java-2.4", 6, 4, 4, 4, 8),
        new OldClient("java-2.5", 7, 5, 4, 4, 8),
        new OldClient("librdkafka", 5, 3, 3, 1, 7)
    );

    /** The lowest versions that carry the group instance id of a static member. */
    private static final Map<ApiKeys, Short> STATIC_MIN_VERSIONS = Map.of(
        ApiKeys.JOIN_GROUP, (short) 5,
        ApiKeys.SYNC_GROUP, (short) 3,
        ApiKeys.HEARTBEAT, (short) 3,
        ApiKeys.OFFSET_COMMIT, (short) 7
    );

    /**
     * Draws the settings of a classic consumer that starts. The session timeout is sometimes out
     * of the bounds of the coordinator (group.min.session.timeout.ms is 1000 ms), and some
     * consumers cap their versions like an older client: a static consumer keeps the versions
     * that carry its group instance id.
     */
    static ClassicConfig draw(Random classicRng, HeartbeatSimulation.Params params, String instanceId) {
        int sessionTimeoutMs = 3000 + classicRng.nextInt(19) * 500;
        int roll = classicRng.nextInt(100);
        if (roll < 2) {
            sessionTimeoutMs = 500;
        } else if (roll < 4) {
            sessionTimeoutMs = params.classicMaxSessionTimeoutMs + 5000;
        } else if (roll < 12) {
            sessionTimeoutMs = 12_000 + classicRng.nextInt(19) * 1000;
        }
        int heartbeatIntervalMs = 100 + classicRng.nextInt(Math.max(1, Math.min(3000, sessionTimeoutMs / 3) - 100));
        int maxPollIntervalMs = 4000 + classicRng.nextInt(25) * 500;
        ClassicConfig config = new ClassicConfig(sessionTimeoutMs, heartbeatIntervalMs, maxPollIntervalMs, "latest", Map.of());
        if (classicRng.nextDouble() >= params.oldClientProbability) return config;
        int pick = classicRng.nextInt(OLD_CLIENTS.size() + 1);
        String client;
        Map<ApiKeys, Short> maxVersions;
        if (pick < OLD_CLIENTS.size()) {
            client = OLD_CLIENTS.get(pick).name();
            maxVersions = OLD_CLIENTS.get(pick).maxVersions();
        } else {
            // A client whose versions do not follow a release.
            client = "random";
            maxVersions = new EnumMap<>(ApiKeys.class);
            for (ApiKeys key : GROUP_REQUESTS) {
                maxVersions.put(key, (short) (key.oldestVersion() + classicRng.nextInt(key.latestVersion() - key.oldestVersion() + 1)));
            }
        }
        if (instanceId != null) {
            STATIC_MIN_VERSIONS.forEach((key, min) -> maxVersions.merge(key, min, (a, b) -> (short) Math.max(a, b)));
        }
        return config.withMaxVersions(client, maxVersions);
    }

    /**
     * A range assignor that writes user data in its subscriptions and in the assignments of the
     * members, as some custom assignors do.
     */
    public static class UserDataAssignor extends RangeAssignor {
        public static final String NAME = "userdata";

        @Override
        public String name() {
            return NAME;
        }

        @Override
        public ByteBuffer subscriptionUserData(Set<String> topics) {
            return ByteBuffer.wrap(new byte[] {1, 2, 3});
        }

        @Override
        public GroupAssignment assign(Cluster metadata, GroupSubscription groupSubscription) {
            Map<String, Assignment> assignments = new HashMap<>();
            super.assign(metadata, groupSubscription).groupAssignment().forEach((memberId, assignment) ->
                assignments.put(memberId, new Assignment(assignment.partitions(), ByteBuffer.wrap(new byte[] {(byte) assignment.partitions().size()}))));
            return new GroupAssignment(assignments);
        }
    }

    /**
     * A cooperative-sticky assignor whose assignment leaves out the members that get no
     * partition, as some leaders do: the coordinator gives them an empty assignment.
     */
    public static class PartialAssignor extends CooperativeStickyAssignor {
        public static final String NAME = "partial-sticky";

        @Override
        public String name() {
            return NAME;
        }

        @Override
        public GroupAssignment assign(Cluster metadata, GroupSubscription groupSubscription) {
            Map<String, Assignment> assignments = new HashMap<>();
            super.assign(metadata, groupSubscription).groupAssignment().forEach((memberId, assignment) -> {
                if (!assignment.partitions().isEmpty()) assignments.put(memberId, assignment);
            });
            return new GroupAssignment(assignments);
        }
    }
}
