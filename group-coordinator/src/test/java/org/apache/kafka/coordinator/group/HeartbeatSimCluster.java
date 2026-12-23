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

import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RegisterBrokerRecord;
import org.apache.kafka.common.metadata.RemoveTopicRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataDelta;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.metadata.PartitionRegistration;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * The brokers and the topics of the simulated cluster, as a KRaft {@link MetadataImage}: the
 * group coordinator gets the image and its deltas, and the brokers answer the requests of the
 * clients from it, as {@code KafkaApis} answers them from its metadata cache. The brokers see a
 * change as soon as it is made.
 * <p>
 * The replicas of a partition are on distinct brokers. A broker is in a rack or in none, and the
 * leader of a partition is its first replica. A topic can be created, deleted, re-created with a
 * new id, grow its partitions, or have a partition reassigned to other brokers, which moves its
 * leader and bumps its leader epoch.
 */
final class HeartbeatSimCluster {

    static final String CLUSTER_ID = "kafka-cluster";

    /**
     * A change of the metadata: the delta from the previous image and the new image.
     */
    record Change(String description, CoordinatorMetadataDelta delta, CoordinatorMetadataImage image, Map<Uuid, String> deletedTopics) { }

    private final int numBrokers;
    private final List<String> brokerRacks;
    private final List<Node> nodes = new ArrayList<>();
    private MetadataImage image = MetadataImage.EMPTY;
    private long version;
    // The names of all the topics ever created, by topic id, in creation order.
    private final Map<Uuid, String> namesById = new LinkedHashMap<>();
    // The highest number of partitions of each topic ever created.
    private final Map<Uuid, Integer> maxPartitionCounts = new LinkedHashMap<>();
    // Whether the replicas of a new topic start at a random broker rather than at broker 0.
    private boolean randomFirstReplica = true;

    /**
     * @param brokerRacks The rack of each broker, null for a broker in no rack.
     */
    HeartbeatSimCluster(List<String> brokerRacks) {
        this.numBrokers = brokerRacks.size();
        this.brokerRacks = brokerRacks;
        MetadataDelta delta = newDelta();
        for (int i = 0; i < numBrokers; i++) {
            delta.replay(new RegisterBrokerRecord()
                .setBrokerId(i)
                .setIncarnationId(new Uuid(0, i + 1))
                .setBrokerEpoch(1)
                .setFenced(false)
                .setRack(brokerRacks.get(i)));
            nodes.add(new Node(i, "localhost", 1969 + i, brokerRacks.get(i)));
        }
        apply(delta);
    }

    /**
     * The replicas of the topics created from now on start at broker 0, so that broker p leads
     * partition p, as in RequestTestUtils#metadataUpdateWith.
     */
    void firstReplicaOnBrokerZero() {
        randomFirstReplica = false;
    }

    private MetadataDelta newDelta() {
        return new MetadataDelta.Builder().setImage(image).build();
    }

    private MetadataImage apply(MetadataDelta delta) {
        MetadataImage previous = image;
        image = delta.apply(new MetadataProvenance(++version, 0, 0L, true));
        return previous;
    }

    private Change change(String description, MetadataDelta delta, Map<Uuid, String> deletedTopics) {
        apply(delta);
        return new Change(description, new KRaftCoordinatorMetadataDelta(delta), coordinatorImage(), deletedTopics);
    }

    // ---------------------------------------------------------------------------------------------
    // Changes.
    // ---------------------------------------------------------------------------------------------

    /**
     * Creates a topic. The replicas of the partitions start at a random broker and its partitions
     * start at the given leader epochs.
     */
    Change createTopic(String name, Uuid id, int numPartitions, int replicationFactor, Random rng, int maxLeaderEpoch) {
        if (image.topics().getTopic(name) != null) throw new IllegalArgumentException("Topic " + name + " exists");
        MetadataDelta delta = newDelta();
        delta.replay(new TopicRecord().setTopicId(id).setName(name));
        int drawnFirstBroker = rng.nextInt(numBrokers);
        int firstBroker = randomFirstReplica ? drawnFirstBroker : 0;
        int factor = Math.min(replicationFactor, numBrokers);
        for (int p = 0; p < numPartitions; p++) {
            List<Integer> replicas = replicas(firstBroker + p, factor);
            delta.replay(new PartitionRecord()
                .setTopicId(id)
                .setPartitionId(p)
                .setReplicas(replicas)
                .setIsr(replicas)
                .setLeader(replicas.get(0))
                .setLeaderEpoch(maxLeaderEpoch <= 0 ? 0 : rng.nextInt(maxLeaderEpoch + 1))
                .setPartitionEpoch(0));
        }
        namesById.put(id, name);
        maxPartitionCounts.put(id, numPartitions);
        return change("create " + name + " (" + shortId(id) + ") with " + numPartitions + " partitions", delta, Map.of());
    }

    private List<Integer> replicas(int first, int factor) {
        List<Integer> replicas = new ArrayList<>();
        for (int i = 0; i < factor; i++) replicas.add((first + i) % numBrokers);
        return replicas;
    }

    Change deleteTopic(String name) {
        TopicImage topic = topic(name);
        MetadataDelta delta = newDelta();
        delta.replay(new RemoveTopicRecord().setTopicId(topic.id()));
        return change("delete " + name + " (" + shortId(topic.id()) + ")", delta, Map.of(topic.id(), name));
    }

    /**
     * Adds partitions to the topic. The replicas of the new partitions follow those of the last
     * partition.
     */
    Change addPartitions(String name, int numPartitions) {
        TopicImage topic = topic(name);
        int current = topic.partitions().size();
        if (numPartitions <= current) throw new IllegalArgumentException("Topic " + name + " has " + current + " partitions");
        PartitionRegistration last = topic.partitions().get(current - 1);
        MetadataDelta delta = newDelta();
        for (int p = current; p < numPartitions; p++) {
            List<Integer> replicas = replicas(last.replicas[0] + p - current + 1, last.replicas.length);
            delta.replay(new PartitionRecord()
                .setTopicId(topic.id())
                .setPartitionId(p)
                .setReplicas(replicas)
                .setIsr(replicas)
                .setLeader(replicas.get(0))
                .setLeaderEpoch(0)
                .setPartitionEpoch(0));
        }
        maxPartitionCounts.put(topic.id(), numPartitions);
        return change("grow " + name + " (" + shortId(topic.id()) + ") from " + current + " to " + numPartitions + " partitions", delta, Map.of());
    }

    /**
     * Moves the replicas of a partition to the next brokers: its leader moves, so its leader
     * epoch is bumped.
     */
    Change reassign(String name, int partition) {
        TopicImage topic = topic(name);
        PartitionRegistration registration = topic.partitions().get(partition);
        List<Integer> replicas = replicas(registration.replicas[0] + 1, registration.replicas.length);
        MetadataDelta delta = newDelta();
        delta.replay(new PartitionChangeRecord()
            .setTopicId(topic.id())
            .setPartitionId(partition)
            .setReplicas(replicas)
            .setIsr(replicas)
            .setLeader(replicas.get(0)));
        return change("reassign " + name + "-" + partition + " to " + replicas, delta, Map.of());
    }

    // ---------------------------------------------------------------------------------------------
    // Views.
    // ---------------------------------------------------------------------------------------------

    private TopicImage topic(String name) {
        TopicImage topic = image.topics().getTopic(name);
        if (topic == null) throw new IllegalArgumentException("Unknown topic " + name);
        return topic;
    }

    CoordinatorMetadataImage coordinatorImage() {
        return new KRaftCoordinatorMetadataImage(image);
    }

    long version() {
        return version;
    }

    /** @return The names of the live topics. */
    Set<String> topicNames() {
        return new TreeSet<>(image.topics().topicNameToIdView().keySet());
    }

    /** @return The number of partitions of the live topic, zero if it does not exist. */
    int partitionCount(String name) {
        TopicImage topic = image.topics().getTopic(name);
        return topic == null ? 0 : topic.partitions().size();
    }

    /** @return The id of the live topic. */
    Optional<Uuid> topicId(String name) {
        TopicImage topic = image.topics().getTopic(name);
        return topic == null ? Optional.empty() : Optional.of(topic.id());
    }

    /** @return The name of the live topic. */
    Optional<String> topicName(Uuid id) {
        TopicImage topic = image.topics().getTopic(id);
        return topic == null ? Optional.empty() : Optional.of(topic.name());
    }

    /** @return The name of a topic that exists or existed, or the id if none had it. */
    String nameOf(Uuid id) {
        return namesById.getOrDefault(id, id.toString());
    }

    /** @return The ids of all the topics with this name, live or deleted, in creation order. */
    List<Uuid> idsOf(String name) {
        List<Uuid> ids = new ArrayList<>();
        namesById.forEach((id, n) -> {
            if (n.equals(name)) ids.add(id);
        });
        return ids;
    }

    /** @return The highest number of partitions that the topic ever had. */
    int maxPartitionCount(Uuid id) {
        return maxPartitionCounts.getOrDefault(id, 0);
    }

    /** @return All the topic ids ever created. */
    Set<Uuid> allTopicIds() {
        return Set.copyOf(namesById.keySet());
    }

    boolean exists(Uuid id, int partition) {
        TopicImage topic = image.topics().getTopic(id);
        return topic != null && topic.partitions().containsKey(partition);
    }

    boolean exists(String name, int partition) {
        TopicImage topic = image.topics().getTopic(name);
        return topic != null && topic.partitions().containsKey(partition);
    }

    /** @return The leader of the partition and its epoch, or empty if the partition does not exist. */
    Optional<int[]> leaderAndEpoch(Uuid id, int partition) {
        PartitionRegistration registration = image.topics().getPartition(id, partition);
        return registration == null ? Optional.empty() : Optional.of(new int[]{registration.leader, registration.leaderEpoch});
    }

    /** @return The racks of the replicas of the partition. */
    Set<String> racks(Uuid id, int partition) {
        PartitionRegistration registration = image.topics().getPartition(id, partition);
        if (registration == null) return Set.of();
        Set<String> racks = new TreeSet<>();
        for (int replica : registration.replicas) {
            if (brokerRacks.get(replica) != null) racks.add(brokerRacks.get(replica));
        }
        return racks;
    }

    List<String> brokerRacks() {
        return brokerRacks;
    }

    /** @return The partition counts of the live topics, by name. */
    Map<String, Integer> partitionCounts() {
        Map<String, Integer> counts = new TreeMap<>();
        image.topics().topicsByName().forEach((name, topic) -> counts.put(name, topic.partitions().size()));
        return counts;
    }

    // ---------------------------------------------------------------------------------------------
    // Requests of the clients.
    // ---------------------------------------------------------------------------------------------

    /**
     * KafkaApis#handleTopicMetadataRequest: the metadata of all the topics, or of the requested
     * ones. A requested name that is not a topic gets UNKNOWN_TOPIC_OR_PARTITION (the brokers do
     * not create topics), and a requested id that is not a topic gets UNKNOWN_TOPIC_ID without a
     * name.
     */
    MetadataResponse metadataResponse(MetadataRequest.Builder request) {
        List<MetadataResponseData.MetadataResponseTopic> topics = new ArrayList<>();
        if (request.isAllTopics()) {
            image.topics().topicsByName().values().stream()
                .sorted((a, b) -> a.name().compareTo(b.name()))
                .forEach(topic -> topics.add(topicMetadata(topic)));
        } else {
            // A request with topic ids is a request by topic id: its names are ignored.
            Set<Uuid> ids = new LinkedHashSet<>(request.topicIds());
            ids.remove(Uuid.ZERO_UUID);
            if (!ids.isEmpty()) {
                for (Uuid id : ids) {
                    TopicImage topic = image.topics().getTopic(id);
                    topics.add(topic != null ? topicMetadata(topic) : new MetadataResponseData.MetadataResponseTopic()
                        .setErrorCode(Errors.UNKNOWN_TOPIC_ID.code())
                        .setName(null)
                        .setTopicId(id));
                }
            } else {
                for (String name : new LinkedHashSet<>(request.topics())) {
                    TopicImage topic = image.topics().getTopic(name);
                    topics.add(topic != null ? topicMetadata(topic) : new MetadataResponseData.MetadataResponseTopic()
                        .setErrorCode(Errors.UNKNOWN_TOPIC_OR_PARTITION.code())
                        .setName(name)
                        .setTopicId(Uuid.ZERO_UUID));
                }
            }
        }
        return MetadataResponse.prepareResponse(ApiKeys.METADATA.latestVersion(), 0, nodes, CLUSTER_ID, 0, topics,
            MetadataResponse.AUTHORIZED_OPERATIONS_OMITTED);
    }

    /** @return The metadata of all the topics, as a broker returns it to a bootstrapping client. */
    MetadataResponse fullMetadataResponse() {
        return metadataResponse(MetadataRequest.Builder.allTopics());
    }

    private static MetadataResponseData.MetadataResponseTopic topicMetadata(TopicImage topic) {
        MetadataResponseData.MetadataResponseTopic metadata = new MetadataResponseData.MetadataResponseTopic()
            .setErrorCode(Errors.NONE.code())
            .setName(topic.name())
            .setTopicId(topic.id())
            .setIsInternal(false);
        new TreeMap<>(topic.partitions()).forEach((index, partition) -> metadata.partitions().add(
            new MetadataResponseData.MetadataResponsePartition()
                .setErrorCode(Errors.NONE.code())
                .setPartitionIndex(index)
                .setLeaderId(partition.leader)
                .setLeaderEpoch(partition.leaderEpoch)
                .setReplicaNodes(toList(partition.replicas))
                .setIsrNodes(toList(partition.isr))
                .setOfflineReplicas(List.of())));
        return metadata;
    }

    private static List<Integer> toList(int[] values) {
        return Arrays.stream(values).boxed().collect(Collectors.toList());
    }

    /** @return The live topics among the ids. */
    Set<Uuid> live(Collection<Uuid> ids) {
        return ids.stream().filter(id -> image.topics().getTopic(id) != null).collect(Collectors.toSet());
    }

    static String shortId(Uuid id) {
        String s = id.toString();
        return s.substring(0, 4);
    }

    @Override
    public String toString() {
        return partitionCounts().toString();
    }
}
