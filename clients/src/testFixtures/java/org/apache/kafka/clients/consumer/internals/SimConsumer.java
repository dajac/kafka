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

import org.apache.kafka.clients.ApiVersions;
import org.apache.kafka.clients.ClientRequest;
import org.apache.kafka.clients.GroupRebalanceConfig;
import org.apache.kafka.clients.LeastLoadedNode;
import org.apache.kafka.clients.MockClient;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.RebalanceConsumer;
import org.apache.kafka.clients.consumer.RebalanceListener;
import org.apache.kafka.clients.consumer.SubscriptionPattern;
import org.apache.kafka.clients.consumer.internals.events.ApplicationEvent;
import org.apache.kafka.clients.consumer.internals.events.ApplicationEventProcessor;
import org.apache.kafka.clients.consumer.internals.events.ApplyAssignmentEvent;
import org.apache.kafka.clients.consumer.internals.events.AssignmentChangeEvent;
import org.apache.kafka.clients.consumer.internals.events.AsyncCommitEvent;
import org.apache.kafka.clients.consumer.internals.events.AsyncPollEvent;
import org.apache.kafka.clients.consumer.internals.events.BackgroundEvent;
import org.apache.kafka.clients.consumer.internals.events.BackgroundEventHandler;
import org.apache.kafka.clients.consumer.internals.events.CommitOnCloseEvent;
import org.apache.kafka.clients.consumer.internals.events.CompletableApplicationEvent;
import org.apache.kafka.clients.consumer.internals.events.CompletableEventReaper;
import org.apache.kafka.clients.consumer.internals.events.ConsumerRebalanceListenerCallbackCompletedEvent;
import org.apache.kafka.clients.consumer.internals.events.CreateFetchRequestsEvent;
import org.apache.kafka.clients.consumer.internals.events.ErrorEvent;
import org.apache.kafka.clients.consumer.internals.events.LeaveGroupOnCloseEvent;
import org.apache.kafka.clients.consumer.internals.events.PartitionsAssignedEvent;
import org.apache.kafka.clients.consumer.internals.events.PartitionsRemovedEvent;
import org.apache.kafka.clients.consumer.internals.events.StopFindCoordinatorOnCloseEvent;
import org.apache.kafka.clients.consumer.internals.events.SyncCommitEvent;
import org.apache.kafka.clients.consumer.internals.events.TopicPatternSubscriptionChangeEvent;
import org.apache.kafka.clients.consumer.internals.events.TopicRe2JPatternSubscriptionChangeEvent;
import org.apache.kafka.clients.consumer.internals.events.TopicSubscriptionChangeEvent;
import org.apache.kafka.clients.consumer.internals.events.UnsubscribeEvent;
import org.apache.kafka.clients.consumer.internals.metrics.AsyncConsumerMetrics;
import org.apache.kafka.clients.consumer.internals.metrics.RebalanceCallbackMetricsManager;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.requests.JoinGroupRequest;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;

import java.lang.reflect.Field;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.kafka.clients.consumer.internals.ConsumerUtils.CONSUMER_METRIC_GROUP;
import static org.apache.kafka.clients.consumer.internals.ConsumerUtils.CONSUMER_METRIC_GROUP_PREFIX;

/**
 * A consumer driven step by step by the heartbeat simulation.
 * <p>
 * The network thread side is the real code of the async consumer: the request managers built by
 * {@link RequestManagers#supplier}, the {@link ApplicationEventProcessor} and the
 * {@link NetworkClientDelegate}, over a {@link MockClient} whose requests the simulation routes
 * to its brokers. {@link #networkThreadRunOnce()} runs {@link ConsumerNetworkThread#runOnce()}
 * where the real consumer would loop in its own thread.
 * <p>
 * The application thread is modeled after {@link AsyncKafkaConsumer} because its blocking calls
 * cannot run on a single thread: {@code poll} (checkInflightPoll, processBackgroundEvents and,
 * with a fetch buffer, pollForFetches and collectFetch), {@code subscribe}, {@code assign},
 * {@code unsubscribe}, {@code commitSync}, {@code commitAsync} and {@code close}. A blocking call
 * becomes a wait that the simulation resumes on a later step of the application thread. The
 * {@link WakeupTrigger} is the real one; {@link #wakeup()} and {@link #interrupt()} come from
 * another thread of the application.
 * <p>
 * The member id is set by the simulation instead of being drawn by the membership manager, so
 * that a seed reproduces the same run.
 */
public class SimConsumer implements SimGroupConsumer {

    /**
     * What the application does with the consumer, drawn by the simulation: whether it subscribes
     * with a rebalance listener, and whether the fetches return records. With records, poll
     * returns the records of the fetch buffer through the real {@link FetchCollector}, after the
     * revocation barrier of collectFetch. Otherwise the fetches return no records, and the
     * positions move forward when poll returns.
     */
    public static final class Options {
        public static final Options DEFAULT = new Options(true, false);

        private final boolean rebalanceListener;
        private final boolean fetchBuffer;

        public Options(boolean rebalanceListener, boolean fetchBuffer) {
            this.rebalanceListener = rebalanceListener;
            this.fetchBuffer = fetchBuffer;
        }

        public boolean rebalanceListener() {
            return rebalanceListener;
        }

        public boolean fetchBuffer() {
            return fetchBuffer;
        }
    }

    private final String name;
    private final Time time;
    private final SimGroupConsumer.Hooks hooks;
    private final Options options;
    private final MockClient client;
    private final SimMetadataUpdater metadataUpdater;
    private final ConsumerConfig config;
    private final ConsumerSubscriptionState subscriptions;
    private final ConsumerMetadata metadata;
    private final BlockingQueue<ApplicationEvent> applicationEventQueue;
    private final BlockingQueue<BackgroundEvent> backgroundEventQueue;
    private final BackgroundEventHandler backgroundEventHandler;
    private final ConsumerNetworkThread networkThread;
    private final RequestManagers requestManagers;
    private final NetworkClientDelegate networkClientDelegate;
    private final ConsumerMembershipManager membershipManager;
    private final ConsumerRebalanceListenerInvoker rebalanceListenerInvoker;
    private final OffsetCommitCallbackInvoker offsetCommitCallbackInvoker;
    private final FetchBuffer fetchBuffer;
    private final AtomicBoolean fetchBufferWokenUp;
    private final FetchCollector<byte[], byte[]> fetchCollector;
    private final PositionsValidator positionsValidator;
    private final WakeupTrigger wakeupTrigger = new WakeupTrigger();
    private final long defaultApiTimeoutMs;
    private final long requestTimeoutMs;
    private final long retryBackoffMs;
    private final boolean autoCommitEnabled;
    private final Set<ClientRequest> seenRequests = new HashSet<>();

    // State of the application thread.
    private AsyncPollEvent inflightPoll;
    private boolean newlySubmittedPoll;
    private CompletableFuture<Map<TopicPartition, OffsetAndMetadata>> lastPendingAsyncCommit;
    private final Deque<BackgroundEvent> pendingBackgroundEvents = new ArrayDeque<>();
    private boolean skipAssignmentEvents;
    private KafkaException firstError;
    private Wait wait;
    private boolean lastWaitTimedOut;
    private boolean lastWaitInterrupted;
    private Operation operation;
    private final List<String> errors = new ArrayList<>();
    // The interrupt flag of the application thread.
    private boolean interrupted;

    // What the application observes through the member state listener of AsyncKafkaConsumer:
    // the generation of groupMetadata(), which keeps the last positive epoch until unsubscribe()
    // resets it, the group assignment snapshot and whether a reconciliation is pending.
    private int groupMetadataGeneration = JoinGroupRequest.UNKNOWN_GENERATION_ID;
    private Set<TopicPartition> groupAssignmentSnapshot = Set.of();
    private volatile boolean hasPendingReconciliation;

    // The number of times the member left the group or was fenced, and its value when each
    // pending PartitionsAssignedEvent was queued.
    private int membershipResets;
    private final Map<BackgroundEvent, Integer> membershipResetsOfAssignmentEvents = new IdentityHashMap<>();

    // Partitions owned according to the rebalance callbacks: from the start of onPartitionsAssigned
    // until the end of onPartitionsRevoked or onPartitionsLost.
    private final Set<TopicPartition> ownedByCallbacks = new LinkedHashSet<>();
    private final Set<TopicPartition> releasing = new LinkedHashSet<>();

    // unsubscribe() ran while the member was STALE: AbstractMembershipManager#leaveGroup keeps it
    // STALE, and the next poll event makes it join again whatever the consumer subscribes to.
    private boolean staleWhenUnsubscribed;
    // A poll event cleared the subscription update of the consumer while the member was leaving:
    // the member does not join with it once it left.
    private String subscriptionUpdateLost;
    // The leave of an unsubscribe() completed by a fencing or a fatal error left the subscription
    // in place.
    private boolean leaveCompletedWithSubscription;
    // The partitions that a reconciliation applied to the subscription state before its
    // onPartitionsAssigned threw: the reconciliation fails without updating the current assignment.
    private final Set<TopicPartition> appliedBeforeFailedAssignCallback = new HashSet<>();
    private boolean assignmentEventStale;
    // The last unsubscribe() threw before its leave completed, and the network thread applied a
    // subscription change since, while the member was still preparing to leave.
    private boolean unsubscribeThrew;
    private boolean subscribedAfterUnsubscribeThrew;

    private boolean closed;

    /**
     * A wait of the application thread: a future to complete, a condition to become true, or a
     * time to reach.
     */
    private static final class Wait {
        final CompletableFuture<?> future;
        final BooleanSupplier ready;
        final long untilMs;
        final boolean interruptible;
        final Runnable continuation;

        Wait(CompletableFuture<?> future, BooleanSupplier ready, long untilMs, boolean interruptible, Runnable continuation) {
            this.future = future;
            this.ready = ready;
            this.untilMs = untilMs;
            this.interruptible = interruptible;
            this.continuation = continuation;
        }

        boolean isDone() {
            if (future != null) return future.isDone();
            return ready != null && ready.getAsBoolean();
        }

        boolean hasCondition() {
            return future != null || ready != null;
        }
    }

    /** What a step of a call does next: run its next phase, wait, or return. */
    private enum Step { CONTINUE, WAIT, RETURN }

    /**
     * A call of the user into the consumer.
     */
    private abstract static class Operation {
        final String description;

        Operation(String description) {
            this.description = description;
        }

        /** Runs one step of the operation, returns true when the call returns. */
        abstract boolean step();
    }

    public SimConsumer(
        String name,
        String memberId,
        Time time,
        Map<String, Object> configs,
        MetadataResponse bootstrapMetadata,
        SimGroupConsumer.Hooks hooks
    ) {
        this(name, memberId, time, configs, bootstrapMetadata, hooks, Options.DEFAULT);
    }

    public SimConsumer(
        String name,
        String memberId,
        Time time,
        Map<String, Object> configs,
        MetadataResponse bootstrapMetadata,
        SimGroupConsumer.Hooks hooks,
        Options options
    ) {
        this.name = name;
        this.time = time;
        this.hooks = hooks;
        this.options = options;

        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, name);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.putAll(configs);
        this.config = new ConsumerConfig(props);
        this.defaultApiTimeoutMs = config.getInt(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG);
        this.requestTimeoutMs = config.getInt(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG);
        this.retryBackoffMs = config.getLong(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG);
        this.autoCommitEnabled = config.getBoolean(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG);

        LogContext logContext = new LogContext("[Consumer " + name + "] ");
        Metrics metrics = new Metrics(time);
        this.subscriptions = new ConsumerSubscriptionState(logContext, AutoOffsetResetStrategy.EARLIEST);
        this.metadata = new ConsumerMetadata(config, subscriptions, logContext, new ClusterResourceListeners());
        this.metadataUpdater = new SimMetadataUpdater(metadata, time, this, hooks);
        this.client = new MockClient(time, metadataUpdater) {
            // The metadata lists the nodes in a random order (Cluster shuffles them), so the first
            // one is not the same from one run to the next. The node with the lowest id that is
            // not backing off is chosen instead, so that a seed reproduces the same run.
            @Override
            public LeastLoadedNode leastLoadedNode(long now) {
                return metadata.fetch().nodes().stream()
                    .sorted(Comparator.comparingInt(Node::id))
                    .filter(node -> !connectionFailed(node))
                    .findFirst()
                    .map(node -> new LeastLoadedNode(node, true))
                    .orElse(new LeastLoadedNode(null, false));
            }
        };
        this.metadataUpdater.bootstrap(bootstrapMetadata);

        // Mirrors the test constructor of AsyncKafkaConsumer that takes a KafkaClient.
        AsyncConsumerMetrics asyncConsumerMetrics = new AsyncConsumerMetrics(metrics, CONSUMER_METRIC_GROUP);
        this.applicationEventQueue = new LinkedBlockingQueue<>();
        this.backgroundEventQueue = new LinkedBlockingQueue<>() {
            @Override
            public boolean add(BackgroundEvent event) {
                if (event.type() == BackgroundEvent.Type.PARTITIONS_ASSIGNED) {
                    membershipResetsOfAssignmentEvents.put(event, membershipResets);
                }
                return super.add(event);
            }
        };
        this.backgroundEventHandler = new BackgroundEventHandler(
            backgroundEventQueue,
            time,
            asyncConsumerMetrics
        );
        this.fetchBuffer = new FetchBuffer(logContext);
        this.fetchBufferWokenUp = wokenUpFlag(fetchBuffer);
        FetchMetricsManager fetchMetricsManager = new FetchMetricsManager(
            metrics,
            new FetchMetricsRegistry(CONSUMER_METRIC_GROUP_PREFIX)
        );
        this.fetchCollector = new FetchCollector<>(
            logContext,
            metadata,
            subscriptions,
            new FetchConfig(config),
            new Deserializers<>(new ByteArrayDeserializer(), new ByteArrayDeserializer(), metrics),
            fetchMetricsManager,
            time
        );
        this.positionsValidator = new PositionsValidator(logContext, time, subscriptions, metadata);
        Supplier<NetworkClientDelegate> networkClientDelegateSupplier = NetworkClientDelegate.supplier(
            time,
            config,
            logContext,
            client,
            metadata,
            backgroundEventHandler,
            false,
            asyncConsumerMetrics
        );
        this.offsetCommitCallbackInvoker = new OffsetCommitCallbackInvoker(
            new ConsumerInterceptors<>(List.of(), metrics)
        );
        Supplier<RequestManagers> requestManagersSupplier = RequestManagers.supplier(
            time,
            logContext,
            backgroundEventHandler,
            metadata,
            subscriptions,
            fetchBuffer,
            config,
            new GroupRebalanceConfig(config, GroupRebalanceConfig.ProtocolType.CONSUMER),
            new ApiVersions(),
            fetchMetricsManager,
            networkClientDelegateSupplier,
            Optional.empty(),
            metrics,
            offsetCommitCallbackInvoker,
            new MemberStateListener() {
                // Mirrors the member state listener of AsyncKafkaConsumer: updateGroupMetadata
                // ignores an empty epoch, so the generation keeps the last positive epoch.
                @Override
                public void onMemberEpochUpdated(Optional<Integer> memberEpoch, String memberId) {
                    memberEpoch.ifPresent(epoch -> groupMetadataGeneration = epoch);
                    // The epoch is empty when the member leaves the group or is fenced.
                    if (memberEpoch.isEmpty()) membershipResets++;
                }

                @Override
                public void onGroupAssignmentUpdated(Set<TopicPartition> partitions) {
                    groupAssignmentSnapshot = Set.copyOf(partitions);
                }

                @Override
                public void onMemberStateChange(MemberState memberState) {
                    hasPendingReconciliation = memberState == MemberState.RECONCILING;
                }
            },
            Optional.empty(),
            positionsValidator
        );
        Supplier<ApplicationEventProcessor> applicationEventProcessorSupplier = ApplicationEventProcessor.supplier(
            logContext,
            metadata,
            subscriptions,
            requestManagersSupplier
        );
        this.networkThread = new ConsumerNetworkThread(
            logContext,
            time,
            applicationEventQueue,
            new CompletableEventReaper(logContext),
            applicationEventProcessorSupplier,
            networkClientDelegateSupplier,
            requestManagersSupplier,
            asyncConsumerMetrics
        );
        this.networkThread.initializeResources();
        this.requestManagers = requestManagersSupplier.get();
        this.networkClientDelegate = networkClientDelegateSupplier.get();
        this.membershipManager = requestManagers.consumerMembershipManager.orElseThrow();
        setMemberId(membershipManager, memberId);

        this.rebalanceListenerInvoker = new ConsumerRebalanceListenerInvoker(
            logContext,
            subscriptions,
            time,
            new RebalanceCallbackMetricsManager(metrics)
        );
        // subscribe(topics) without a listener keeps none.
        if (options.rebalanceListener()) {
            this.subscriptions.setRebalanceListener(new RecordingListener(), new MockConsumer<>("earliest"));
        }
    }

    /**
     * Replaces the member id that the membership manager drew with {@code Uuid.randomUuid()}. The
     * coordinator orders members by member id in places, so a seed reproduces its run only if the
     * member ids are drawn from the seed too. The field is final and has no setter.
     */
    private static void setMemberId(AbstractMembershipManager<?, ?> manager, String memberId) {
        try {
            Field field = AbstractMembershipManager.class.getDeclaredField("memberId");
            field.setAccessible(true);
            field.set(manager, memberId);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * @return The flag that FetchBuffer#awaitWakeup waits for: set when completed fetches are
     *         added or when the buffer is woken up, cleared by the wait.
     */
    private static AtomicBoolean wokenUpFlag(FetchBuffer buffer) {
        try {
            Field field = FetchBuffer.class.getDeclaredField("wokenup");
            field.setAccessible(true);
            return (AtomicBoolean) field.get(buffer);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * @return The target assignment of the membership manager, by topic id.
     */
    private Map<Uuid, SortedSet<Integer>> targetAssignment() {
        try {
            Field field = AbstractMembershipManager.class.getDeclaredField("currentTargetAssignment");
            field.setAccessible(true);
            return ((AbstractMembershipManager.LocalAssignment) field.get(membershipManager)).partitions;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private final class RecordingListener implements RebalanceListener {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
            releasing.addAll(partitions);
            maybeThrow("onPartitionsRevoked");
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
            ownedByCallbacks.addAll(partitions);
            hooks.onCallback(SimConsumer.this, "onPartitionsAssigned", Set.copyOf(partitions));
            maybeThrow("onPartitionsAssigned");
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
            releasing.addAll(partitions);
            maybeThrow("onPartitionsLost");
        }

        /** The user code of the callback fails after it took or released the partitions. */
        private void maybeThrow(String method) {
            if (hooks.callbackThrows(SimConsumer.this, method)) {
                throw new IllegalStateException("The application failed in " + method);
            }
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Network thread.
    // ---------------------------------------------------------------------------------------------

    /**
     * Runs one iteration of the network thread loop. Unlike the real thread, which logs and
     * swallows them, exceptions propagate to the simulation.
     */
    public void networkThreadRunOnce() {
        if (closed) return;
        MemberState before = state();
        boolean subscribedBefore = subscriptions.hasAutoAssignedPartitions();
        noteSubscriptionUpdatesLostWhileLeaving();
        List<CompletableApplicationEvent<?>> subscriptionChanges = queuedSubscriptionChangesDuringLeave(before);
        networkThread.runOnce();
        MemberState after = state();
        for (CompletableApplicationEvent<?> event : subscriptionChanges) {
            if (event.future().isDone() && !event.future().isCompletedExceptionally()) subscribedAfterUnsubscribeThrew = true;
        }
        checkJoinWithoutSubscription(before, after);
        checkSubscriptionClearedByEarlierLeave(before, after, subscribedBefore);
        checkSubscriptionUpdateLost(after);
    }

    /**
     * @return The subscription changes that the network thread is about to handle while the
     *         leave of an unsubscribe() that threw prepares.
     */
    private List<CompletableApplicationEvent<?>> queuedSubscriptionChangesDuringLeave(MemberState state) {
        List<CompletableApplicationEvent<?>> changes = new ArrayList<>();
        if (!unsubscribeThrew || state != MemberState.PREPARE_LEAVING) return changes;
        for (ApplicationEvent event : applicationEventQueue) {
            if (event instanceof TopicSubscriptionChangeEvent || event instanceof TopicPatternSubscriptionChangeEvent ||
                event instanceof TopicRe2JPatternSubscriptionChangeEvent) {
                changes.add((CompletableApplicationEvent<?>) event);
            }
        }
        return changes;
    }

    /**
     * Checks that the member does not join the group without a subscription: the empty
     * assignment it gets revokes the partitions that the application assigned manually.
     */
    private void checkJoinWithoutSubscription(MemberState before, MemberState after) {
        if (before == MemberState.JOINING || after != MemberState.JOINING || subscriptions.hasAutoAssignedPartitions()) return;
        String kind;
        String cause;
        if (staleWhenUnsubscribed) {
            kind = "stale-member-rejoins-after-unsubscribe";
            cause = ": unsubscribe() left the member STALE and the poll event reset its poll timer";
        } else if (before == MemberState.UNSUBSCRIBED) {
            kind = "subscription-update-kept-after-unsubscribe";
            cause = ": the subscription update of a subscribe() that no poll event saw survived the unsubscribe(), and the " +
                "poll event of the manual assignment found it (AbstractMembershipManager#onConsumerPoll)";
        } else {
            kind = "join-without-subscription";
            cause = "";
        }
        String manual = subscriptions.hasNoSubscriptionOrUserAssignment() ? "" : ", with the manual assignment " +
            new TreeSet<>(subscriptions.assignedPartitions().stream().map(TopicPartition::toString).collect(Collectors.toList()));
        hooks.onClientIssue(this, kind, name + " was " + before + " and joins the group without a subscription" + manual + cause);
    }

    /**
     * AbstractMembershipManager#clearAssignmentAndLeaveGroup unsubscribes once the
     * onPartitionsRevoked of the leave completes: checks that it does not clear the subscription
     * of a subscribe() that came after the unsubscribe() that threw.
     */
    private void checkSubscriptionClearedByEarlierLeave(MemberState before, MemberState after, boolean subscribedBefore) {
        if (before != MemberState.PREPARE_LEAVING || !subscribedBefore || subscriptions.hasAutoAssignedPartitions() ||
            !subscribedAfterUnsubscribeThrew) {
            return;
        }
        subscribedAfterUnsubscribeThrew = false;
        hooks.onClientIssue(this, "subscription-cleared-by-earlier-leave", name + " subscribed again after an unsubscribe() " +
            "that threw before its leave completed; the onPartitionsRevoked of that leave ran on a later poll, and its completion " +
            "cleared the new subscription while the member was " + before + " (now " + after + ")");
    }

    /**
     * Checks that a consumer that polls with a subscription does not stay out of the group
     * because a poll event cleared its subscription update while the member was leaving.
     */
    private void checkSubscriptionUpdateLost(MemberState after) {
        if (after != MemberState.UNSUBSCRIBED || !subscriptions.hasAutoAssignedPartitions() || membershipManager.subscriptionUpdated() ||
            !inPoll() || subscriptionUpdateLost == null) {
            return;
        }
        hooks.onClientIssue(this, "subscription-update-lost-while-leaving", name + " polls subscribed to " +
            subscriptions.subscription() + " but its member is UNSUBSCRIBED and will not join: " + subscriptionUpdateLost);
        subscriptionUpdateLost = null;
    }

    /**
     * AbstractMembershipManager#onConsumerPoll clears the subscription update before it checks
     * that the member is UNSUBSCRIBED. Before the network thread processes its application
     * events, follows the update through the queued subscription changes and poll events: a poll
     * event that clears it while the member is leaving loses it.
     */
    private void noteSubscriptionUpdatesLostWhileLeaving() {
        MemberState state = state();
        boolean updated = membershipManager.subscriptionUpdated();
        for (ApplicationEvent event : applicationEventQueue) {
            if (event instanceof TopicSubscriptionChangeEvent || event instanceof TopicPatternSubscriptionChangeEvent ||
                event instanceof TopicRe2JPatternSubscriptionChangeEvent) {
                updated = true;
            } else if (event instanceof AsyncPollEvent) {
                if (updated && (state == MemberState.LEAVING || state == MemberState.PREPARE_LEAVING)) {
                    subscriptionUpdateLost = "a poll event cleared the subscription update while the member was " + state;
                }
                updated = false;
            }
        }
    }

    @Override
    public String protocol() {
        return "consumer";
    }

    @Override
    public long backgroundThreadRunOnce() {
        networkThreadRunOnce();
        return -1;
    }

    @Override
    public MockClient client() {
        return client;
    }

    /**
     * @return The requests sent by the network client delegate since the last call.
     */
    @Override
    public List<ClientRequest> newRequests() {
        List<ClientRequest> result = new ArrayList<>();
        for (ClientRequest request : client.requests()) {
            if (seenRequests.add(request)) result.add(request);
        }
        seenRequests.retainAll(client.requests());
        return result;
    }

    // ---------------------------------------------------------------------------------------------
    // Application thread.
    // ---------------------------------------------------------------------------------------------

    private void addApplicationEvent(ApplicationEvent event) {
        // ApplicationEventHandler#add
        event.setEnqueuedMs(time.milliseconds());
        applicationEventQueue.add(event);
        hooks.wakeupNetworkThread(this);
    }

    private void waitFor(CompletableFuture<?> future, long untilMs, Runnable continuation) {
        waitFor(future, null, untilMs, false, continuation);
    }

    private void waitFor(CompletableFuture<?> future, BooleanSupplier ready, long untilMs, boolean interruptible, Runnable continuation) {
        if (wait != null) throw new IllegalStateException("Already waiting");
        wait = new Wait(future, ready, untilMs, interruptible, continuation);
    }

    private void sleep(long durationMs, Runnable continuation) {
        waitFor(null, null, time.milliseconds() + durationMs, false, continuation);
    }

    /**
     * @return True if the application thread is in a call into the consumer.
     */
    @Override
    public boolean inCall() {
        return operation != null;
    }

    @Override
    public String currentCall() {
        return operation == null ? "none" : operation.description;
    }

    private boolean inPoll() {
        return operation != null && operation.description.startsWith("poll");
    }

    /**
     * Runs one step of the application thread: resumes a wait if it is over, then the current
     * call. Returns true if the call returned.
     */
    @Override
    public boolean applicationThreadStep() {
        if (closed && operation == null) return true;
        if (wait != null) {
            Wait current = wait;
            if (!current.isDone()) {
                if (current.interruptible && interrupted) {
                    // The blocked call throws InterruptException.
                    wait = null;
                    lastWaitInterrupted = true;
                    current.continuation.run();
                    lastWaitInterrupted = false;
                    if (wait != null) return false;
                    return finishStep();
                }
                if (time.milliseconds() < current.untilMs) return false;
                // ConsumerUtils#getResult throws a TimeoutException, or the wait is over.
                wait = null;
                lastWaitTimedOut = current.hasCondition();
                current.continuation.run();
                lastWaitTimedOut = false;
                if (wait != null) return false;
                return finishStep();
            }
            wait = null;
            current.continuation.run();
            if (wait != null) return false;
        }
        return finishStep();
    }

    private boolean finishStep() {
        if (operation == null) return true;
        if (operation.step()) {
            operation = null;
            return true;
        }
        return false;
    }

    private void start(Operation op) {
        if (operation != null) throw new IllegalStateException("Call " + operation.description + " in progress");
        if (closed) throw new IllegalStateException("Closed");
        operation = op;
    }

    /**
     * consumer.wakeup(), from another thread of the application: WakeupTrigger#wakeup completes
     * the future that the application thread waits on, or wakes up the fetch buffer, or makes the
     * next blocking call throw.
     */
    @Override
    public void wakeup() {
        if (closed) return;
        wakeupTrigger.wakeup();
    }

    /**
     * Thread#interrupt of the application thread: a call blocked on a future throws
     * InterruptException.
     */
    @Override
    public boolean interrupt() {
        // The interrupt lands on a call blocked on a future that has not completed; a call that
        // is about to return, or that does not block, misses it.
        if (closed || wait == null || !wait.interruptible || wait.isDone()) return false;
        interrupted = true;
        return true;
    }

    /**
     * The blocked call throws InterruptException; the application clears the interrupt flag of
     * its thread before it calls the consumer again.
     */
    private void throwInterrupt(String call) {
        interrupted = false;
        InterruptException error = new InterruptException("Interrupted waiting for " + call);
        // InterruptException sets the interrupt flag of the thread that creates it, the thread of
        // the simulation here.
        Thread.interrupted();
        recordError(call, error);
    }

    /**
     * WakeupTrigger#maybeTriggerWakeup at the top of the poll loop.
     *
     * @return False if poll throws WakeupException.
     */
    private boolean maybeTriggerWakeup(String call) {
        try {
            wakeupTrigger.maybeTriggerWakeup();
            return true;
        } catch (WakeupException e) {
            recordError(call, e);
            return false;
        }
    }

    /**
     * consumer.subscribe(topics): AsyncKafkaConsumer#subscribeInternal.
     */
    @Override
    public void subscribe(Set<String> topics) {
        // A subscription to no topics is an unsubscription.
        if (topics.isEmpty()) {
            unsubscribe();
            return;
        }
        subscribe("subscribe" + new TreeSet<>(topics), deadlineMs -> {
            // Clear the buffered data which are not a part of newly assigned topics.
            Set<TopicPartition> retained = new HashSet<>();
            for (TopicPartition tp : subscriptions.assignedPartitions()) {
                if (topics.contains(tp.topic())) retained.add(tp);
            }
            fetchBuffer.retainAll(retained);
            return new TopicSubscriptionChangeEvent(new HashSet<>(topics), deadlineMs);
        });
    }

    /**
     * consumer.subscribe(pattern): AsyncKafkaConsumer#subscribeInternal(Pattern, ...). The network
     * thread matches the pattern against the topics of the metadata when the metadata changes.
     */
    @Override
    public void subscribe(Pattern pattern) {
        subscribe("subscribe(" + pattern + ")", deadlineMs -> new TopicPatternSubscriptionChangeEvent(pattern, deadlineMs));
    }

    /**
     * consumer.subscribe(SubscriptionPattern): AsyncKafkaConsumer#subscribeToRegex. The
     * coordinator resolves the pattern.
     */
    @Override
    public void subscribe(SubscriptionPattern pattern) {
        subscribe("subscribe(" + pattern + ")", deadlineMs -> new TopicRe2JPatternSubscriptionChangeEvent(pattern, deadlineMs));
    }

    private void subscribe(String description, LongFunction<CompletableApplicationEvent<Void>> newEvent) {
        // A later subscription brings the member back into the group normally.
        staleWhenUnsubscribed = false;
        leaveCompletedWithSubscription = false;

        addAndGet(description, "subscribe", () -> newEvent.apply(time.milliseconds() + defaultApiTimeoutMs));
    }

    /**
     * consumer.assign(partitions): AsyncKafkaConsumer#assign. The AssignmentChangeEvent assigns
     * the partitions in the subscription state, or fails if the consumer subscribes.
     */
    @Override
    public void assign(Set<TopicPartition> partitions) {
        if (partitions.isEmpty()) {
            unsubscribe();
            return;
        }
        addAndGet("assign" + new TreeSet<>(partitions.stream().map(TopicPartition::toString).collect(Collectors.toList())), "assign", () -> {
            Set<TopicPartition> retained = new HashSet<>();
            for (TopicPartition tp : subscriptions.assignedPartitions()) {
                if (partitions.contains(tp)) retained.add(tp);
            }
            fetchBuffer.retainAll(retained);
            return new AssignmentChangeEvent(time.milliseconds(), time.milliseconds() + defaultApiTimeoutMs, partitions);
        });
    }

    /**
     * A call that adds an event and blocks on it: ApplicationEventHandler#addAndGet, which throws
     * InterruptException if the thread is interrupted before or while it waits. The event stays
     * queued for the network thread either way.
     */
    private void addAndGet(String description, String call, Supplier<CompletableApplicationEvent<Void>> newEvent) {
        start(new Operation(description) {
            boolean started;
            boolean done;

            @Override
            boolean step() {
                if (!started) {
                    started = true;
                    CompletableApplicationEvent<Void> event = newEvent.get();
                    addApplicationEvent(event);
                    if (interrupted) {
                        throwInterrupt(call);
                        return true;
                    }
                    waitFor(
                        event.future(),
                        null,
                        event.deadlineMs(),
                        true,
                        () -> {
                            if (lastWaitInterrupted) {
                                throwInterrupt(call);
                            } else if (lastWaitTimedOut) {
                                recordError(call, new TimeoutException("Timed out waiting for " + call));
                            } else if (event.future().isCompletedExceptionally()) {
                                // ConsumerUtils#getResult throws the error of the event.
                                try {
                                    event.future().join();
                                } catch (CompletionException e) {
                                    recordError(call, e.getCause() instanceof IllegalStateException ?
                                        (IllegalStateException) e.getCause() : ConsumerUtils.maybeWrapAsKafkaException(e.getCause()));
                                }
                            }
                            done = true;
                        }
                    );
                    return false;
                }
                return done;
            }
        });
    }

    /**
     * consumer.poll(timeout): AsyncKafkaConsumer#poll, repeated iterations of checkInflightPoll
     * until the timeout. Without a fetch buffer, the poll returns no records because the fetches
     * return none, but the positions of the fetchable partitions move forward as if the records
     * were consumed. With a fetch buffer, each iteration runs pollForFetches: collectFetch, with
     * its revocation barrier, and the wait for the fetch buffer.
     */
    @Override
    public void poll(long timeoutMs) {
        long deadlineMs = time.milliseconds() + timeoutMs;
        start(options.fetchBuffer() ? new FetchingPoll(timeoutMs, deadlineMs) : new Operation("poll(" + timeoutMs + ")") {
            boolean firstPass = true;
            boolean iterating;

            @Override
            boolean step() {
                if (!iterating) {
                    // The do/while loop of poll: one iteration at least, then until the timer expires.
                    if (!firstPass && time.milliseconds() >= deadlineMs) {
                        consumeRecords();
                        return true;
                    }
                    if (firstPass && !checkSubscribed()) return true;
                    // The fetch buffer waits between the iterations: a wakeup ends the wait, and
                    // the next iteration throws.
                    if (!maybeTriggerWakeup("poll")) return true;
                    if (!startCheckInflightPoll(firstPass, deadlineMs)) return true;
                    firstPass = false;
                    iterating = true;
                }
                if (!continueProcessBackgroundEvents()) return false;
                iterating = false;
                if (!finishCheckInflightPoll()) return true;
                // pollForFetches waits until the next step.
                if (time.milliseconds() >= deadlineMs) {
                    consumeRecords();
                    return true;
                }
                return false;
            }
        });
    }

    /**
     * AsyncKafkaConsumer#poll checks the subscription first.
     *
     * @return False if poll throws.
     */
    private boolean checkSubscribed() {
        if (subscriptions.hasNoSubscriptionOrUserAssignment()) {
            recordError("poll", new IllegalStateException("Consumer is not subscribed to any topics or assigned any partitions"));
            return false;
        }
        return true;
    }

    /**
     * AsyncKafkaConsumer#poll with records: the loop of checkInflightPoll and pollForFetches.
     */
    private final class FetchingPoll extends Operation {
        private final long deadlineMs;
        private boolean firstPass = true;
        // 0: top of the loop, 1: background events, 2: first collectFetch, 3: wait for the fetch
        // buffer, 4: second collectFetch.
        private int phase;
        private boolean collecting;
        private Boolean collected;

        FetchingPoll(long timeoutMs, long deadlineMs) {
            super("poll(" + timeoutMs + ")");
            this.deadlineMs = deadlineMs;
        }

        @Override
        boolean step() {
            while (true) {
                Step next;
                switch (phase) {
                    case 0:
                        next = startIteration();
                        break;
                    case 1:
                        next = processEvents();
                        break;
                    case 2:
                    case 4:
                        next = collect();
                        break;
                    default:
                        next = Step.WAIT;
                        break;
                }
                if (next != Step.CONTINUE) return next == Step.RETURN;
            }
        }

        /** The top of the loop of poll, then the first half of checkInflightPoll. */
        private Step startIteration() {
            if (!firstPass && time.milliseconds() >= deadlineMs) return Step.RETURN;
            if (firstPass && !checkSubscribed()) return Step.RETURN;
            if (!maybeTriggerWakeup("poll")) return Step.RETURN;
            if (!startCheckInflightPoll(firstPass, deadlineMs)) return Step.RETURN;
            firstPass = false;
            phase = 1;
            return Step.CONTINUE;
        }

        /** processBackgroundEvents, then the second half of checkInflightPoll. */
        private Step processEvents() {
            if (!continueProcessBackgroundEvents()) return Step.WAIT;
            if (!finishCheckInflightPoll()) return Step.RETURN;
            phase = 2;
            return Step.CONTINUE;
        }

        /** collectFetch, before and after the wait for the fetch buffer. */
        private Step collect() {
            if (!collecting) {
                collecting = true;
                collected = null;
                if (collectFetch(result -> collected = result)) return Step.WAIT;
            }
            if (collected == null) return Step.WAIT;
            collecting = false;
            Boolean result = collected;
            collected = null;
            // Records, or poll throws.
            if (result == Boolean.TRUE || failed) return Step.RETURN;
            if (phase == 4) {
                phase = 0;
                return Step.CONTINUE;
            }
            return awaitFetchBuffer();
        }

        /** pollForFetches waits for the fetch buffer, which a wakeup wakes up. */
        private Step awaitFetchBuffer() {
            long remainingMs = Math.max(0, deadlineMs - time.milliseconds());
            long pollTimeoutMs = Math.min(networkThread.maximumTimeToWait(), remainingMs);
            if (pollTimeoutMs > retryBackoffMs) {
                Set<TopicPartition> buffered = fetchBuffer.bufferedPartitions();
                if (subscriptions.numAssignedPartitions() == 0 || !subscriptions.hasAllFetchPositions() ||
                    subscriptions.hasFetchablePartitions(tp -> !buffered.contains(tp))) {
                    pollTimeoutMs = retryBackoffMs;
                }
            }
            try {
                wakeupTrigger.setFetchAction(fetchBuffer);
            } catch (WakeupException e) {
                recordError("poll", e);
                return Step.RETURN;
            }
            phase = 3;
            waitFor(null, fetchBufferWokenUp::get, time.milliseconds() + pollTimeoutMs, false, () -> {
                fetchBufferWokenUp.compareAndSet(true, false);
                wakeupTrigger.clearTask();
                phase = 4;
            });
            return Step.WAIT;
        }

        private boolean failed;

        /**
         * AsyncKafkaConsumer#collectFetch: waits for the reconciliation check of the inflight
         * poll event when a reconciliation is pending, then collects the records of the fetch
         * buffer once the positions are validated.
         *
         * @param done Called with true if records were returned, false otherwise.
         * @return True if the application thread waits for the reconciliation check.
         */
        private boolean collectFetch(Consumer<Boolean> done) {
            if (hasPendingReconciliation && inflightPoll != null && !inflightPoll.isReconciliationCheckComplete()) {
                long timeoutMs = inflightPoll.deadlineMs() - time.milliseconds();
                if (timeoutMs <= 0) {
                    done.accept(false);
                    return false;
                }
                CompletableFuture<Void> check = inflightPoll.reconciliationCheckFuture();
                wakeupTrigger.setActiveTask(check);
                waitFor(check, time.milliseconds() + timeoutMs, () -> {
                    wakeupTrigger.clearTask();
                    if (lastWaitTimedOut) {
                        done.accept(false);
                    } else if (check.isCompletedExceptionally()) {
                        // ConsumerUtils#getResult throws the WakeupException; the inflight poll
                        // event stays for the next poll.
                        try {
                            check.join();
                        } catch (CompletionException e) {
                            recordError("poll", ConsumerUtils.maybeWrapAsKafkaException(e.getCause()));
                        }
                        failed = true;
                        done.accept(false);
                    } else {
                        done.accept(collectFromBuffer());
                    }
                });
                return true;
            }
            done.accept(collectFromBuffer());
            return false;
        }

        /**
         * @return True if records were returned; failed is set if poll throws.
         */
        private boolean collectFromBuffer() {
            Fetch<byte[], byte[]> fetch;
            try {
                if (!positionsValidator.canSkipUpdateFetchPositions() && inflightPoll != null &&
                    !inflightPoll.isValidatePositionsComplete()) {
                    return false;
                }
                fetch = fetchCollector.collectFetch(fetchBuffer);
            } catch (KafkaException e) {
                recordError("poll", e);
                failed = true;
                return false;
            }
            if (fetch.isEmpty()) return false;
            checkRevocationBarrier(fetch);
            // sendPrefetches
            addApplicationEvent(new CreateFetchRequestsEvent(deadlineMs));
            Map<TopicPartition, Long> positions = new HashMap<>();
            for (Map.Entry<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> entry : fetch.records().entrySet()) {
                if (entry.getValue().isEmpty()) continue;
                ConsumerSubscriptionState.FetchPosition position = subscriptions.position(entry.getKey());
                positions.put(entry.getKey(), position != null ? position.offset :
                    entry.getValue().get(entry.getValue().size() - 1).offset() + 1);
            }
            if (!positions.isEmpty()) hooks.onRecords(SimConsumer.this, positions);
            return true;
        }

        /**
         * The barrier of collectFetch keeps the records of the partitions that a pending
         * reconciliation revokes from being returned until the network thread checked the
         * reconciliation for the inflight poll event. A wakeup completes the future of that check
         * exceptionally, and the next poll reuses the event as if the check were done.
         */
        private void checkRevocationBarrier(Fetch<byte[], byte[]> fetch) {
            if (!hasPendingReconciliation || inflightPoll == null || !inflightPoll.reconciliationCheckFuture().isCompletedExceptionally() ||
                inflightPoll.isValidatePositionsComplete()) {
                return;
            }
            Map<Uuid, String> names = metadata.topicNames();
            Set<TopicPartition> target = new HashSet<>();
            targetAssignment().forEach((topicId, partitions) -> {
                String topic = names.get(topicId);
                if (topic != null) partitions.forEach(p -> target.add(new TopicPartition(topic, p)));
            });
            Set<String> revoked = new TreeSet<>();
            fetch.records().forEach((tp, records) -> {
                if (!records.isEmpty() && !target.contains(tp)) revoked.add(tp.toString());
            });
            if (revoked.isEmpty()) return;
            hooks.onClientIssue(SimConsumer.this, "wakeup-skips-revocation-barrier", name + " poll returns records of " + revoked +
                ", which the pending reconciliation revokes: a wakeup completed the reconciliation check of the inflight poll " +
                "event exceptionally, and this poll reused the event before the network thread checked the reconciliation");
        }
    }

    /**
     * First half of AsyncKafkaConsumer#checkInflightPoll, up to processBackgroundEvents.
     *
     * @return False if poll throws.
     */
    private boolean startCheckInflightPoll(boolean firstPass, long deadlineMs) {
        if (inflightPoll != null && (firstPass || inflightPoll.isComplete())) {
            if (!maybeClearPreviousInflightPoll()) return false;
        }
        newlySubmittedPoll = false;
        if (inflightPoll == null) {
            inflightPoll = new AsyncPollEvent(deadlineMs, time.milliseconds());
            newlySubmittedPoll = true;
            addApplicationEvent(inflightPoll);
        }
        offsetCommitCallbackInvoker.executeCallbacks();
        startProcessBackgroundEvents(false);
        return true;
    }

    /**
     * Second half of AsyncKafkaConsumer#checkInflightPoll.
     *
     * @return False if poll throws.
     */
    private boolean finishCheckInflightPoll() {
        if (firstError != null) {
            KafkaException error = firstError;
            firstError = null;
            inflightPoll = null;
            recordError("poll", error);
            return false;
        }
        if (inflightPoll != null) {
            if (inflightPoll.isComplete()) {
                Optional<KafkaException> error = inflightPoll.error();
                inflightPoll = null;
                if (error.isPresent()) {
                    recordError("poll", error.get());
                    return false;
                }
            } else if (!newlySubmittedPoll && inflightPoll.isExpired(time) && inflightPoll.isValidatePositionsComplete()) {
                inflightPoll = null;
            }
        }
        return true;
    }

    private boolean maybeClearPreviousInflightPoll() {
        if (inflightPoll.isComplete()) {
            Optional<KafkaException> error = inflightPoll.error();
            if (error.isPresent()) {
                inflightPoll = null;
                recordError("poll", error.get());
                return false;
            }
            // A completed event that filled the fetch buffer is kept, so that its records are
            // returned first.
            if (fetchBuffer.isEmpty() || !options.fetchBuffer()) inflightPoll = null;
        } else if (inflightPoll.isExpired(time) && inflightPoll.isValidatePositionsComplete()) {
            inflightPoll = null;
        }
        return true;
    }

    /**
     * @return The number of background events drained.
     */
    private int startProcessBackgroundEvents(boolean skipAssignmentEvents) {
        this.skipAssignmentEvents = skipAssignmentEvents;
        List<BackgroundEvent> drained = backgroundEventHandler.drainEvents();
        pendingBackgroundEvents.addAll(drained);
        return drained.size();
    }

    /**
     * AsyncKafkaConsumer#processBackgroundEvents(boolean) and its BackgroundEventProcessor,
     * resumable after the blocking addAndGet of the ApplyAssignmentEvent and after a callback.
     *
     * @return True when all the drained events are processed.
     */
    private boolean continueProcessBackgroundEvents() {
        while (!pendingBackgroundEvents.isEmpty()) {
            if (wait != null) return false;
            BackgroundEvent event = pendingBackgroundEvents.poll();
            try {
                Integer resetsWhenQueued = membershipResetsOfAssignmentEvents.remove(event);
                if (skipAssignmentEvents && event.type() == BackgroundEvent.Type.PARTITIONS_ASSIGNED) {
                    ((PartitionsAssignedEvent) event).future().completeExceptionally(
                        new KafkaException("Assignment event skipped because consumer is unsubscribing"));
                    continue;
                }
                switch (event.type()) {
                    case ERROR:
                        throw ((ErrorEvent) event).error();
                    case PARTITIONS_ASSIGNED:
                        processPartitionsAssigned((PartitionsAssignedEvent) event, resetsWhenQueued);
                        break;
                    case PARTITIONS_REMOVED:
                        PartitionsRemovedEvent removed = (PartitionsRemovedEvent) event;
                        invokeRebalanceCallbackAndNotifyBackgroundThread(
                            removed.methodName(), removed.partitions(), removed.future());
                        break;
                    default:
                        throw new IllegalArgumentException("Background event type " + event.type() + " was not expected");
                }
            } catch (Throwable t) {
                KafkaException e = ConsumerUtils.maybeWrapAsKafkaException(t);
                if (firstError == null) firstError = e;
            }
        }
        return wait == null;
    }

    /**
     * @return Why the assignment event belongs to a reconciliation that is not current any more,
     *         null if it is current.
     */
    private String staleReasonOf(PartitionsAssignedEvent event, int resetsWhenQueued) {
        if (membershipManager.state() != MemberState.RECONCILING) return "member is " + membershipManager.state();
        if (!membershipManager.reconciliationInProgress()) return "no reconciliation in progress";
        if (membershipResets != resetsWhenQueued) return "member left the group or was fenced and rejoined";
        return null;
    }

    private void processPartitionsAssigned(PartitionsAssignedEvent event, int resetsWhenQueued) {
        String staleReason = staleReasonOf(event, resetsWhenQueued);
        boolean stale = staleReason != null;
        if (stale) {
            hooks.onStaleAssignmentApplied(this, event.assignedPartitions(), event.addedPartitions(), staleReason);
        }
        // applyNewAssignment: addAndGet(ApplyAssignmentEvent), then the callback.
        ApplyAssignmentEvent applyEvent = new ApplyAssignmentEvent(event.assignedPartitions(), event.addedPartitions());
        addApplicationEvent(applyEvent);
        waitFor(applyEvent.future(), applyEvent.deadlineMs(), () -> {
            if (lastWaitTimedOut || applyEvent.future().isCompletedExceptionally()) {
                KafkaException error = new KafkaException("Failed to apply the new assignment");
                addApplicationEvent(new ConsumerRebalanceListenerCallbackCompletedEvent(
                    ConsumerRebalanceListenerMethodName.ON_PARTITIONS_ASSIGNED, event.future(), Optional.of(error)));
                if (firstError == null) firstError = error;
                return;
            }
            if (!subscriptions.hasRebalanceListener()) {
                // The application thread completes the future, and the continuations that the
                // membership manager attached to it run on this thread.
                event.future().complete(null);
            } else {
                // The assignment of an aborted reconciliation stays in the subscription state
                // whether its callback fails or not (stale-assignment-applied).
                assignmentEventStale = stale;
                invokeRebalanceCallbackAndNotifyBackgroundThread(
                    ConsumerRebalanceListenerMethodName.ON_PARTITIONS_ASSIGNED, event.addedPartitions(), event.future());
                assignmentEventStale = false;
            }
        });
    }

    private void invokeRebalanceCallbackAndNotifyBackgroundThread(
        ConsumerRebalanceListenerMethodName methodName,
        SortedSet<TopicPartition> partitions,
        CompletableFuture<Void> future
    ) {
        ConsumerRebalanceListenerCallbackCompletedEvent invokedEvent = AsyncKafkaConsumer.invokeRebalanceCallbacks(
            rebalanceListenerInvoker,
            methodName,
            partitions,
            future
        );
        // The user code of the callback runs for a while before it returns.
        long durationMs = subscriptions.hasRebalanceListener() ? hooks.callbackDurationMs(this, methodName.fullyQualifiedMethodName()) : 0;
        boolean staleAssignment = assignmentEventStale;
        Runnable callbackReturns = () -> {
            if (methodName != ConsumerRebalanceListenerMethodName.ON_PARTITIONS_ASSIGNED && subscriptions.hasRebalanceListener()) {
                Set<TopicPartition> released = new LinkedHashSet<>(releasing);
                ownedByCallbacks.removeAll(released);
                releasing.clear();
                // The membership manager invokes a revocation that failed again on its next
                // reconciliation.
                hooks.onCallback(this, (methodName == ConsumerRebalanceListenerMethodName.ON_PARTITIONS_REVOKED ?
                    "onPartitionsRevoked" : "onPartitionsLost") + (invokedEvent.error().isPresent() ? " threw" : ""), released);
            }
            if (methodName == ConsumerRebalanceListenerMethodName.ON_PARTITIONS_ASSIGNED && invokedEvent.error().isPresent() && !staleAssignment) {
                appliedBeforeFailedAssignCallback.addAll(partitions);
            }
            addApplicationEvent(invokedEvent);
            if (invokedEvent.error().isPresent() && firstError == null) firstError = invokedEvent.error().get();
        };
        if (durationMs > 0) {
            sleep(durationMs, callbackReturns);
        } else {
            callbackReturns.run();
        }
    }

    private void consumeRecords() {
        Map<TopicPartition, Long> positions = new HashMap<>();
        for (TopicPartition tp : subscriptions.fetchablePartitions(tp -> true)) {
            ConsumerSubscriptionState.FetchPosition position = subscriptions.position(tp);
            if (position == null) continue;
            int records = hooks.recordsPerPoll(this, tp);
            if (records <= 0) continue;
            subscriptions.position(tp, new ConsumerSubscriptionState.FetchPosition(
                position.offset + records,
                position.offsetEpoch,
                position.currentLeader
            ));
            positions.put(tp, position.offset + records);
        }
        if (!positions.isEmpty()) hooks.onRecords(this, positions);
    }

    // ---------------------------------------------------------------------------------------------
    // Commits.
    // ---------------------------------------------------------------------------------------------

    /**
     * consumer.commitSync() or consumer.commitSync(offsets): AsyncKafkaConsumer#commitSync. The
     * application thread waits for the offsets to be ready, for the pending async commit, then
     * for the commit, without processing the background events.
     */
    @Override
    public void commitSync(Optional<Map<TopicPartition, OffsetAndMetadata>> offsets, long timeoutMs) {
        String call = offsets.isPresent() ? "commitSync(" + offsets.get() + ")" : "commitSync()";
        start(new CommitSync(call, "commitSync", offsets, timeoutMs));
    }

    private final class CommitSync extends Operation {
        private final String call;
        private final Optional<Map<TopicPartition, OffsetAndMetadata>> offsets;
        private final long timeoutMs;
        private int phase;
        private long requestDeadlineMs;
        private SyncCommitEvent event;
        private Throwable error;

        CommitSync(String description, String call, Optional<Map<TopicPartition, OffsetAndMetadata>> offsets, long timeoutMs) {
            super(description);
            this.call = call;
            this.offsets = offsets;
            this.timeoutMs = timeoutMs;
        }

        @Override
        boolean step() {
            switch (phase) {
                case 0:
                    return submit();
                case 1:
                    if (!event.offsetsReady().isDone()) return report(new TimeoutException("Timed out waiting for the offsets to commit"));
                    requestDeadlineMs = time.milliseconds() + timeoutMs;
                    phase = 2;
                    if (awaitPendingAsyncCommits()) return false;
                    return awaitCommit();
                case 2:
                    return awaitCommit();
                default:
                    return report(result());
            }
        }

        /** AsyncKafkaConsumer#commit: the event, then the wait for the offsets to be ready. */
        private boolean submit() {
            offsetCommitCallbackInvoker.executeCallbacks();
            if (offsets.isPresent() && offsets.get().isEmpty()) return true;
            event = new SyncCommitEvent(offsets, time.milliseconds() + timeoutMs);
            addApplicationEvent(event);
            phase = 1;
            waitFor(event.offsetsReady(), time.milliseconds() + defaultApiTimeoutMs, () -> { });
            return false;
        }

        /**
         * awaitPendingAsyncCommitsAndExecuteCommitCallbacks, which a wakeup interrupts.
         *
         * @return True if the application thread waits.
         */
        private boolean awaitPendingAsyncCommits() {
            if (lastPendingAsyncCommit == null) return false;
            CompletableFuture<Void> futureToAwait = new CompletableFuture<>();
            CompletableFuture<Map<TopicPartition, OffsetAndMetadata>> pending = lastPendingAsyncCommit;
            pending.whenComplete((v, t) -> futureToAwait.complete(null));
            wakeupTrigger.setActiveTask(futureToAwait);
            waitFor(futureToAwait, requestDeadlineMs, () -> {
                wakeupTrigger.clearTask();
                if (futureToAwait.isDone() && !futureToAwait.isCompletedExceptionally()) lastPendingAsyncCommit = null;
                if (lastWaitTimedOut) {
                    error = new TimeoutException("Timed out waiting for the pending async commits");
                } else if (futureToAwait.isCompletedExceptionally()) {
                    error = new WakeupException();
                } else {
                    offsetCommitCallbackInvoker.executeCallbacks();
                }
            });
            return true;
        }

        /** The wait for the commit, which a wakeup interrupts. */
        private boolean awaitCommit() {
            if (error != null) return report(error);
            phase = 3;
            CompletableFuture<Map<TopicPartition, OffsetAndMetadata>> commitFuture = event.future();
            wakeupTrigger.setActiveTask(commitFuture);
            waitFor(commitFuture, requestDeadlineMs, wakeupTrigger::clearTask);
            return false;
        }

        /** @return The error that commitSync throws, null if none. */
        private Throwable result() {
            if (!event.future().isDone()) return new TimeoutException("commitSync timed out");
            if (!event.future().isCompletedExceptionally()) return null;
            try {
                event.future().join();
                return null;
            } catch (Exception e) {
                return e.getCause() != null ? e.getCause() : e;
            }
        }

        private boolean report(Throwable result) {
            hooks.onCommitCompleted(SimConsumer.this, call, offsets.orElse(Map.of()), result);
            return true;
        }
    }

    /**
     * consumer.commitAsync() or consumer.commitAsync(offsets, callback): AsyncKafkaConsumer#commitAsync.
     * The application thread waits for the offsets to be ready; the result is reported when the
     * commit completes.
     */
    @Override
    public void commitAsync(Optional<Map<TopicPartition, OffsetAndMetadata>> offsets) {
        String call = offsets.isPresent() ? "commitAsync(" + offsets.get() + ")" : "commitAsync()";
        start(new Operation(call) {
            AsyncCommitEvent event;

            @Override
            boolean step() {
                if (event == null) {
                    offsetCommitCallbackInvoker.executeCallbacks();
                    if (offsets.isPresent() && offsets.get().isEmpty()) return true;
                    event = new AsyncCommitEvent(offsets);
                    addApplicationEvent(event);
                    waitFor(event.offsetsReady(), time.milliseconds() + defaultApiTimeoutMs, () -> { });
                    return false;
                }
                lastPendingAsyncCommit = event.future().whenComplete((committed, error) -> {
                    Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
                    hooks.onCommitCompleted(SimConsumer.this, "commitAsync", offsets.orElse(committed == null ? Map.of() : committed), cause);
                });
                return true;
            }
        });
    }

    /**
     * consumer.unsubscribe(): AsyncKafkaConsumer#unsubscribe and its
     * processBackgroundEvents(future, timer, ignoreErrorEventException, skipAssignmentEvents).
     * Each iteration processes the background events without the assignment events, then
     * returns if the UnsubscribeEvent is done; without events, it waits up to 100 ms for the
     * event and returns as soon as it completes, without processing the events queued since.
     * An error of an event other than an authorization error is thrown, and so is the error of
     * the UnsubscribeEvent other than a timeout; the group metadata is reset only otherwise.
     */
    @Override
    public void unsubscribe() {
        start(new Unsubscribe());
    }

    private final class Unsubscribe extends Operation {
        private UnsubscribeEvent event;
        private long deadlineMs;
        private boolean processing;
        private boolean hadEvents;
        private boolean done;

        Unsubscribe() {
            super("unsubscribe");
        }

        @Override
        boolean step() {
            if (done) return true;
            if (event == null) submit();
            if (!processing) {
                processing = true;
                hadEvents = startProcessBackgroundEvents(true) > 0;
            }
            if (!continueProcessBackgroundEvents()) return false;
            processing = false;
            if (throwBackgroundError()) return true;
            if (event.future().isDone()) return finish();
            if (!hadEvents) {
                awaitEvent();
                return false;
            }
            if (time.milliseconds() >= deadlineMs) return timedOut();
            return false;
        }

        /**
         * The errors of the background events are thrown, except authorization errors.
         *
         * @return True if unsubscribe throws.
         */
        private boolean throwBackgroundError() {
            KafkaException error = firstError;
            firstError = null;
            if (error == null || error instanceof GroupAuthorizationException || error instanceof TopicAuthorizationException) return false;
            recordError("unsubscribe", error);
            return true;
        }

        private void submit() {
            fetchBuffer.retainAll(Set.of());
            deadlineMs = time.milliseconds() + defaultApiTimeoutMs;
            event = new UnsubscribeEvent(deadlineMs);
            if (state() == MemberState.STALE) staleWhenUnsubscribed = true;
            unsubscribeThrew = true;
            subscribedAfterUnsubscribeThrew = false;
            addApplicationEvent(event);
        }

        /** getResult(future, 100 ms): returns as soon as the event completes. */
        private void awaitEvent() {
            waitFor(event.future(), null, time.milliseconds() + 100, true, () -> {
                if (lastWaitInterrupted) {
                    throwInterrupt("unsubscribe");
                    done = true;
                } else if (event.future().isDone()) {
                    done = finish();
                } else if (time.milliseconds() >= deadlineMs) {
                    done = timedOut();
                }
            });
        }

        /** The TimeoutException of processBackgroundEvents is caught. */
        private boolean timedOut() {
            unsubscribeThrew = false;
            resetGroupMetadata();
            return true;
        }

        private boolean finish() {
            unsubscribeThrew = false;
            if (event.future().isCompletedExceptionally()) {
                Throwable cause;
                try {
                    event.future().join();
                    cause = null;
                } catch (CompletionException e) {
                    cause = e.getCause();
                }
                if (!(cause instanceof TimeoutException)) {
                    recordError("unsubscribe", cause instanceof IllegalStateException ? (IllegalStateException) cause :
                        ConsumerUtils.maybeWrapAsKafkaException(cause));
                    return true;
                }
                resetGroupMetadata();
                return true;
            }
            resetGroupMetadata();
            checkLeaveCompletedWithSubscription();
            return true;
        }

        /**
         * Checks that the leave cleared the subscription: a fencing or a fatal error while the
         * member is PREPARE_LEAVING completes it without clearing the subscription.
         */
        private void checkLeaveCompletedWithSubscription() {
            MemberState state = state();
            if (!subscriptions.hasAutoAssignedPartitions() || state != MemberState.UNSUBSCRIBED && state != MemberState.FATAL) return;
            leaveCompletedWithSubscription = true;
            hooks.onClientIssue(SimConsumer.this, "unsubscribe-completed-by-fencing", name + " unsubscribe() returns with " +
                "the member " + state + " but still subscribed to " + subscriptions.subscription() + " with " +
                new TreeSet<>(subscriptions.assignedPartitions().stream().map(TopicPartition::toString).collect(Collectors.toList())) +
                " assigned: a fencing or a fatal error completed the leave while the member was PREPARE_LEAVING" +
                (!backgroundEventQueue.isEmpty() ? ", and its onPartitionsRevoked is still queued" : ""));
        }
    }

    /**
     * AsyncKafkaConsumer#resetGroupMetadata.
     */
    private void resetGroupMetadata() {
        groupMetadataGeneration = JoinGroupRequest.UNKNOWN_GENERATION_ID;
    }

    /**
     * consumer.close(): the group part of AsyncKafkaConsumer#close, with a timer of the smaller of
     * the timeout and request.timeout.ms. Wakeups are disabled; the auto-commit commits the
     * consumed positions with commitSync, then the CommitOnCloseEvent and the
     * StopFindCoordinatorOnCloseEvent; the rebalance callbacks run on the application thread, then
     * the LeaveGroupOnCloseEvent and the wait for the pending async commit; the network thread
     * cleanup sends the leave heartbeat if it is still pending. Errors are swallowed.
     */
    @Override
    public void close(CloseOptions.GroupMembershipOperation membershipOperation, long timeoutMs) {
        start(new Close(membershipOperation, timeoutMs));
    }

    private final class Close extends Operation {
        private final CloseOptions.GroupMembershipOperation membershipOperation;
        private final long timeoutMs;
        private int phase;
        private long deadlineMs;
        private CommitSync autoCommit;
        private LeaveGroupOnCloseEvent leaveEvent;

        Close(CloseOptions.GroupMembershipOperation membershipOperation, long timeoutMs) {
            super("close(" + membershipOperation + ")");
            this.membershipOperation = membershipOperation;
            this.timeoutMs = timeoutMs;
        }

        @Override
        boolean step() {
            if (phase == 0) start();
            if (phase == 1 && !commitAndRunCallbacks()) return false;
            if (phase == 2) {
                phase = 3;
                leaveEvent = new LeaveGroupOnCloseEvent(deadlineMs, membershipOperation);
                addApplicationEvent(leaveEvent);
            }
            if (phase == 3) {
                // ApplicationEventHandler#addAndGet: the background events are not processed.
                if (!leaveEvent.future().isDone() && time.milliseconds() < deadlineMs) return false;
                phase = 4;
            }
            if (phase == 4) {
                // awaitPendingAsyncCommitsAndExecuteCommitCallbacks
                if (lastPendingAsyncCommit != null && !lastPendingAsyncCommit.isDone() && time.milliseconds() < deadlineMs) return false;
                phase = 5;
            }
            // ConsumerNetworkThread#cleanup
            ConsumerNetworkThread.runAtClose(requestManagers.entries(), networkClientDelegate, time.milliseconds());
            networkClientDelegate.poll(0, time.milliseconds());
            closed = true;
            return true;
        }

        private void start() {
            deadlineMs = time.milliseconds() + Math.min(timeoutMs, requestTimeoutMs);
            wakeupTrigger.disableWakeups();
            phase = 1;
            if (autoCommitEnabled) {
                autoCommit = new CommitSync("close: commitSync()", "close-commitSync", Optional.empty(),
                    Math.max(0, deadlineMs - time.milliseconds()));
            }
        }

        /**
         * The auto-commit, the CommitOnCloseEvent and the StopFindCoordinatorOnCloseEvent, then
         * the rebalance callbacks.
         *
         * @return False if the application thread waits.
         */
        private boolean commitAndRunCallbacks() {
            if (autoCommit != null) {
                if (!autoCommit.step()) return false;
                autoCommit = null;
            }
            addApplicationEvent(new CommitOnCloseEvent());
            addApplicationEvent(new StopFindCoordinatorOnCloseEvent());
            phase = 2;
            return !runRebalanceCallbacksOnClose();
        }
    }

    /**
     * AsyncKafkaConsumer#runRebalanceCallbacksOnClose: onPartitionsRevoked if the generation of
     * the group metadata is positive, onPartitionsLost otherwise. The error of the callback is
     * swallowed.
     *
     * @return True if the callback is running.
     */
    private boolean runRebalanceCallbacksOnClose() {
        Set<TopicPartition> assignedPartitions = groupAssignmentSnapshot;
        if (assignedPartitions.isEmpty()) return false;
        SortedSet<TopicPartition> droppedPartitions = new TreeSet<>(AbstractMembershipManager.TOPIC_PARTITION_COMPARATOR);
        droppedPartitions.addAll(assignedPartitions);
        String method;
        if (groupMetadataGeneration > 0) {
            MemberState state = state();
            if (state == MemberState.STALE || state == MemberState.FENCED || state == MemberState.FATAL) {
                hooks.onClientIssue(this, "close-revokes-after-membership-lost", name + " close() calls onPartitionsRevoked " +
                    droppedPartitions + " while the member is " + state + " at epoch " + membershipManager.memberEpoch() +
                    ": the group metadata kept the generation " + groupMetadataGeneration);
            }
            rebalanceListenerInvoker.invokePartitionsRevoked(droppedPartitions);
            method = "onPartitionsRevoked";
        } else {
            rebalanceListenerInvoker.invokePartitionsLost(droppedPartitions);
            method = "onPartitionsLost";
        }
        if (!subscriptions.hasRebalanceListener()) return false;
        long durationMs = hooks.callbackDurationMs(this, method);
        Runnable callbackReturns = () -> {
            Set<TopicPartition> released = new LinkedHashSet<>(releasing);
            ownedByCallbacks.removeAll(released);
            releasing.clear();
            hooks.onCallback(this, method, released);
        };
        if (durationMs > 0) {
            sleep(durationMs, callbackReturns);
            return true;
        }
        callbackReturns.run();
        return false;
    }

    /**
     * The process stops: no more requests or callbacks.
     */
    @Override
    public void crash() {
        closed = true;
        operation = null;
        wait = null;
    }

    private void recordError(String call, RuntimeException error) {
        errors.add(call + ": " + error.getClass().getSimpleName() + ": " + error.getMessage());
    }

    // ---------------------------------------------------------------------------------------------
    // Observations.
    // ---------------------------------------------------------------------------------------------

    @Override
    public String name() {
        return name;
    }

    public Options options() {
        return options;
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public String memberId() {
        return membershipManager.memberId();
    }

    @Override
    public Optional<String> instanceId() {
        return membershipManager.groupInstanceId();
    }

    @Override
    public int memberEpoch() {
        return membershipManager.memberEpoch();
    }

    public MemberState state() {
        return membershipManager.state();
    }

    /** @return The generation of groupMetadata(). */
    public int groupMetadataGeneration() {
        return groupMetadataGeneration;
    }

    /** @return True if the leave of the last unsubscribe() completed with the subscription in place. */
    public boolean leaveCompletedWithSubscription() {
        return leaveCompletedWithSubscription;
    }

    @Override
    public boolean isStable() {
        return state() == MemberState.STABLE;
    }

    @Override
    public boolean isFatal() {
        return state() == MemberState.FATAL;
    }

    @Override
    public String stateName() {
        return state().toString();
    }

    public Map<Uuid, SortedSet<Integer>> currentAssignment() {
        return membershipManager.currentAssignment().partitions;
    }

    public boolean reconciliationInProgress() {
        return membershipManager.reconciliationInProgress();
    }

    @Override
    public Set<TopicPartition> assignedPartitions() {
        return subscriptions.assignedPartitions();
    }

    /**
     * @return The partitions that the callbacks took and did not release; without a rebalance
     *         listener, the application owns the assignment.
     */
    @Override
    public Set<TopicPartition> ownedByCallbacks() {
        if (!options.rebalanceListener()) return Set.copyOf(subscriptions.assignedPartitions());
        return Set.copyOf(ownedByCallbacks);
    }

    @Override
    public boolean manuallyAssigned() {
        return !subscriptions.hasNoSubscriptionOrUserAssignment() && !subscriptions.hasAutoAssignedPartitions();
    }

    @Override
    public Set<String> subscription() {
        return subscriptions.subscription();
    }

    @Override
    public boolean metadataStalled() {
        return metadataUpdater.stalled();
    }

    @Override
    public Set<TopicPartition> partitionsWithoutPosition() {
        Set<TopicPartition> partitions = new TreeSet<>(Comparator.comparing(TopicPartition::toString));
        for (TopicPartition tp : subscriptions.assignedPartitions()) {
            if (subscriptions.position(tp) == null) partitions.add(tp);
        }
        return partitions;
    }

    @Override
    public boolean leaderKnown(TopicPartition partition) {
        return metadata.currentLeader(partition).leader.isPresent();
    }

    @Override
    public int partitionCount(String topic) {
        Integer count = metadata.fetch().partitionCountForTopic(topic);
        return count == null ? 0 : count;
    }

    @Override
    public Optional<Integer> lastSeenLeaderEpoch(TopicPartition partition) {
        return metadata.lastSeenLeaderEpoch(partition);
    }

    @Override
    public String describeMetadata(TopicPartition partition) {
        return "topicId=" + metadata.topicIds().get(partition.topic()) + " leader=" +
            metadata.currentLeader(partition).leader.map(Node::idString).orElse("none") + " lastSeenEpoch=" +
            metadata.lastSeenLeaderEpoch(partition).map(String::valueOf).orElse("none");
    }

    /** @return The topic id of the topic in the metadata of the client, if it knows it. */
    public Optional<Uuid> topicId(String topic) {
        return Optional.ofNullable(metadata.topicIds().get(topic));
    }

    /**
     * @return The errors thrown to the application since the last call.
     */
    @Override
    public List<String> drainErrors() {
        List<String> drained = List.copyOf(errors);
        errors.clear();
        return drained;
    }

    @Override
    public boolean waiting() {
        return wait != null;
    }

    /**
     * @return The partitions that a reconciliation applied to the subscription state before its
     *         onPartitionsAssigned threw, which the consumer still has assigned but which are not
     *         in the current assignment of its member, the one that its heartbeats report.
     */
    public Set<TopicPartition> partitionsKeptAfterFailedAssignCallback() {
        Map<Uuid, String> names = metadata.topicNames();
        Set<TopicPartition> current = new HashSet<>();
        currentAssignment().forEach((topicId, partitions) -> {
            String topic = names.get(topicId);
            if (topic != null) partitions.forEach(p -> current.add(new TopicPartition(topic, p)));
        });
        appliedBeforeFailedAssignCallback.removeIf(tp -> current.contains(tp) || !subscriptions.isAssigned(tp));
        return Set.copyOf(appliedBeforeFailedAssignCallback);
    }

    /** @return The partitions with records in the fetch buffer. */
    public Set<TopicPartition> bufferedPartitions() {
        return fetchBuffer.bufferedPartitions();
    }

    /** @return True if poll waits for the reconciliation check of the inflight poll event in collectFetch. */
    public boolean waitingAtRevocationBarrier() {
        return wait != null && inflightPoll != null && wait.future == inflightPoll.reconciliationCheckFuture();
    }

    @Override
    public String networkState() {
        return "coordinator=" + requestManagers.coordinatorRequestManager.flatMap(CoordinatorRequestManager::coordinator)
            .map(n -> n.idString()).orElse("none") + " inflight=" + client.requests().size() +
            " unsent=" + networkClientDelegate.unsentRequests().size() + " pending-bg=" + pendingBackgroundEvents.size() +
            " call=" + currentCall() + " waiting=" + (wait != null);
    }

    @Override
    public String toString() {
        return name + "(" + memberId().substring(0, 4) + ", epoch=" + memberEpoch() + ", " + state() +
            ", assigned=" + assignedPartitions() + ", owned=" + ownedByCallbacks() + ")";
    }
}
