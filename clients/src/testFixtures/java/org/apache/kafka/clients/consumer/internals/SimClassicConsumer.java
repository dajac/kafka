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
import org.apache.kafka.clients.ClientResponse;
import org.apache.kafka.clients.GroupRebalanceConfig;
import org.apache.kafka.clients.LeastLoadedNode;
import org.apache.kafka.clients.MockClient;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.RebalanceConsumer;
import org.apache.kafka.clients.consumer.RebalanceListener;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.SynchronousQueue;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.kafka.clients.consumer.internals.ConsumerUtils.CONSUMER_METRIC_GROUP_PREFIX;

/**
 * A consumer using the classic protocol, driven step by step by the heartbeat simulation.
 * <p>
 * The group membership is the real {@link ConsumerCoordinator} built as {@link ClassicKafkaConsumer}
 * builds it, with its {@link ConsumerNetworkClient} over a {@link MockClient} whose requests the
 * simulation routes to its brokers, and the real {@link OffsetFetcher} for the positions that
 * have no committed offset.
 * <p>
 * The threads are modeled because they block:
 * <ul>
 *   <li>The heartbeat thread runs the loop of the heartbeat thread of {@link AbstractCoordinator}:
 *       {@link #backgroundThreadRunOnce()} runs it until it waits. Unlike the real thread, which
 *       drops a FindCoordinator request after one backoff and sends a new one after the next,
 *       the model sends the next FindCoordinator request once the previous one completed.</li>
 *   <li>The application thread runs the calls of {@link ClassicKafkaConsumer}. The calls into the
 *       coordinator run with an expired timer, which makes one pass of their loop, and the call
 *       resumes on a later step where the real call would block: when a response arrives, when
 *       the time to the next heartbeat or auto-commit has passed, or after a backoff.</li>
 *   <li>A rebalance callback runs for a while on a thread of its own: the coordinator calls that
 *       may run callbacks (a poll during a rebalance, unsubscribe and close) run on an application
 *       thread that hands over to the simulation and back, so that only one of them runs at a
 *       time. A callback parks the application thread until it returns, while the simulation and
 *       the heartbeat thread go on. A callback that runs in a poll which started outside a
 *       rebalance returns at once.</li>
 *   <li>{@code commitSync} sends the commit with {@code commitOffsetsAsync} and waits for its
 *       future, because the request of {@code commitOffsetsSync} is not reachable from a
 *       resumed call.</li>
 * </ul>
 */
public class SimClassicConsumer implements SimGroupConsumer {

    private final String name;
    private final Time time;
    private final SimGroupConsumer.Hooks hooks;
    private final MockClient client;
    private final SimMetadataUpdater metadataUpdater;
    private final ConsumerNetworkClient networkClient;
    private final ConsumerSubscriptionState subscriptions;
    private final ConsumerMetadata metadata;
    private final ConsumerCoordinator coordinator;
    private final OffsetFetcher offsetFetcher;
    private final boolean autoCommitEnabled;
    private final long retryBackoffMs;
    private final long defaultApiTimeoutMs;
    private final Set<ClientRequest> seenRequests = new HashSet<>();

    // State of the application thread.
    private Operation operation;
    private long waitUntilMs = -1;
    private boolean wakeOnResponse;
    private boolean cachedSubscriptionHasAllFetchPositions;
    private final List<String> errors = new ArrayList<>();

    // The call into the coordinator in progress, when it parked in a rebalance callback.
    private CoordinatorCall coordinatorCall;

    // Partitions owned according to the rebalance callbacks: from the start of onPartitionsAssigned
    // until the end of onPartitionsRevoked or onPartitionsLost.
    private final Set<TopicPartition> ownedByCallbacks = new LinkedHashSet<>();

    private SimHeartbeatThread heartbeatThread;
    private boolean closed;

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

    /**
     * Unwinds the application thread of a consumer that crashed or closed in a callback.
     */
    private static final class Aborted extends Error {
        Aborted() {
            super(null, null, false, false);
        }
    }

    private static final Object RESUME = new Object();
    private static final Object ABORT = new Object();
    private static final Object RETURNED = new Object();

    private static final class Parked {
        final long untilMs;

        Parked(long untilMs) {
            this.untilMs = untilMs;
        }
    }

    /**
     * The application thread for one call into the coordinator that may run rebalance callbacks.
     * The simulation waits until the call returns or parks in a callback, so that only one of the
     * two threads runs at a time.
     */
    private final class ApplicationThread implements Runnable {
        private final Runnable code;
        private final Thread thread;
        private final SynchronousQueue<Object> toThread = new SynchronousQueue<>();
        private final SynchronousQueue<Object> toSimulation = new SynchronousQueue<>();
        private boolean parked;

        ApplicationThread(Runnable code) {
            this.code = code;
            this.thread = new Thread(this, "sim-application-" + name);
            this.thread.setDaemon(true);
        }

        @Override
        public void run() {
            Object result = RETURNED;
            try {
                code.run();
            } catch (Aborted e) {
                // The consumer is gone.
            } catch (Throwable t) {
                result = t;
            }
            put(toSimulation, result);
        }

        /** Starts the call, returns RETURNED, a Throwable, or Parked. */
        Object start() {
            thread.start();
            return awaitThread();
        }

        Object resume() {
            put(toThread, RESUME);
            return awaitThread();
        }

        private Object awaitThread() {
            Object result = take(toSimulation);
            parked = result instanceof Parked;
            return result;
        }

        boolean onThread() {
            return Thread.currentThread() == thread;
        }

        /** Called on the application thread: parks until the simulation resumes it. */
        void park(long untilMs) {
            put(toSimulation, new Parked(untilMs));
            if (take(toThread) == ABORT) throw new Aborted();
        }

        void abort() {
            if (!parked) return;
            put(toThread, ABORT);
            take(toSimulation);
            parked = false;
        }

        private Object take(SynchronousQueue<Object> queue) {
            try {
                return queue.take();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }

        private void put(SynchronousQueue<Object> queue, Object value) {
            try {
                queue.put(value);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    /**
     * A call into the coordinator, on an application thread of its own if it may run a
     * rebalance callback.
     */
    private final class CoordinatorCall {
        private final Runnable code;
        private final ApplicationThread thread;
        private boolean started;
        long parkedUntilMs = -1;
        RuntimeException error;

        CoordinatorCall(Runnable code, boolean mayRunCallbacks) {
            this.code = code;
            this.thread = mayRunCallbacks ? new ApplicationThread(code) : null;
        }

        /** Runs or resumes the call, returns true when it returned. */
        boolean advance() {
            if (thread == null) {
                try {
                    code.run();
                } catch (RuntimeException e) {
                    error = e;
                }
                return true;
            }
            Object result = started ? thread.resume() : thread.start();
            started = true;
            if (result instanceof Parked) {
                parkedUntilMs = ((Parked) result).untilMs;
                return false;
            }
            if (result instanceof RuntimeException) error = (RuntimeException) result;
            else if (result instanceof Error) throw (Error) result;
            return true;
        }
    }

    /**
     * Runs the call into the coordinator, or resumes it once its callback returned.
     *
     * @return True when the call returned, with its error in {@link #coordinatorCallError}.
     */
    private boolean callCoordinator(Runnable code, BooleanSupplier mayRunCallbacks) {
        if (coordinatorCall == null) coordinatorCall = new CoordinatorCall(code, mayRunCallbacks.getAsBoolean());
        if (!coordinatorCall.advance()) {
            sleepUntil(coordinatorCall.parkedUntilMs);
            return false;
        }
        coordinatorCallError = coordinatorCall.error;
        coordinatorCall = null;
        return true;
    }

    private RuntimeException coordinatorCallError;

    /** Whether onLeavePrepare runs a rebalance callback. */
    private boolean holdsPartitions() {
        return subscriptions.hasAutoAssignedPartitions() && !subscriptions.assignedPartitions().isEmpty();
    }

    /**
     * The user code of a rebalance callback runs for a while before it returns.
     */
    private void runCallback(String method) {
        long durationMs = hooks.callbackDurationMs(this, method);
        ApplicationThread thread = coordinatorCall == null ? null : coordinatorCall.thread;
        if (durationMs > 0 && thread != null && thread.onThread()) {
            thread.park(time.milliseconds() + durationMs);
        }
    }

    /**
     * The heartbeat thread of the coordinator. The simulation runs its loop, so the thread itself
     * never starts.
     */
    private final class SimHeartbeatThread extends BaseHeartbeatThread {
        SimHeartbeatThread() {
            super("sim-heartbeat-" + name, true);
        }

        @Override
        public synchronized void start() { }

        @Override
        public void enable() {
            super.enable();
            coordinator.heartbeat().resetTimeouts();
            hooks.wakeupNetworkThread(SimClassicConsumer.this);
        }

        @Override
        public void close() {
            super.close();
            hooks.wakeupNetworkThread(SimClassicConsumer.this);
        }
    }

    public SimClassicConsumer(
        String name,
        Time time,
        Map<String, Object> configs,
        MetadataResponse bootstrapMetadata,
        SimGroupConsumer.Hooks hooks
    ) {
        this.name = name;
        this.time = new BlockingSleepDetector(time);
        this.hooks = hooks;

        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, name);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.putAll(configs);
        ConsumerConfig config = new ConsumerConfig(props);
        this.defaultApiTimeoutMs = config.getInt(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG);
        this.retryBackoffMs = config.getLong(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG);
        this.autoCommitEnabled = config.getBoolean(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG);

        LogContext logContext = new LogContext("[Consumer " + name + "] ");
        Metrics metrics = new Metrics(this.time);
        this.subscriptions = new ConsumerSubscriptionState(logContext, AutoOffsetResetStrategy.EARLIEST);
        this.metadata = new ConsumerMetadata(config, subscriptions, logContext, new ClusterResourceListeners());
        this.metadataUpdater = new SimMetadataUpdater(metadata, this.time, this, hooks);
        this.client = new MockClient(this.time, metadataUpdater) {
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

            @Override
            public List<ClientResponse> poll(long timeoutMs, long now) {
                hooks.beforeClientPoll(SimClassicConsumer.this);
                return super.poll(timeoutMs, now);
            }
        };
        this.metadataUpdater.bootstrap(bootstrapMetadata);

        // Mirrors the test constructor of ClassicKafkaConsumer that takes a KafkaClient.
        int requestTimeoutMs = config.getInt(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG);
        int heartbeatIntervalMs = config.getInt(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG);
        this.networkClient = new ConsumerNetworkClient(
            logContext,
            client,
            metadata,
            this.time,
            retryBackoffMs,
            requestTimeoutMs,
            heartbeatIntervalMs
        );
        GroupRebalanceConfig rebalanceConfig = new GroupRebalanceConfig(
            config.getInt(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG),
            config.getInt(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG),
            heartbeatIntervalMs,
            config.getString(ConsumerConfig.GROUP_ID_CONFIG),
            Optional.ofNullable(config.getString(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG)),
            config.getString(ConsumerConfig.CLIENT_RACK_CONFIG),
            retryBackoffMs,
            config.getLong(ConsumerConfig.RETRY_BACKOFF_MAX_MS_CONFIG)
        );
        List<ConsumerPartitionAssignor> assignors = ConsumerPartitionAssignor.getAssignorInstances(
            config.getList(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG),
            config.originals(Map.of(ConsumerConfig.CLIENT_ID_CONFIG, name))
        );
        this.coordinator = new ConsumerCoordinator(
            rebalanceConfig,
            logContext,
            networkClient,
            assignors,
            metadata,
            subscriptions,
            metrics,
            CONSUMER_METRIC_GROUP_PREFIX,
            this.time,
            autoCommitEnabled,
            config.getInt(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG),
            new ConsumerInterceptors<>(List.of(), metrics),
            false,
            Optional.empty(),
            Optional.of(() -> {
                heartbeatThread = new SimHeartbeatThread();
                return heartbeatThread;
            })
        );
        this.offsetFetcher = new OffsetFetcher(
            logContext,
            networkClient,
            metadata,
            subscriptions,
            this.time,
            retryBackoffMs,
            requestTimeoutMs,
            IsolationLevel.READ_UNCOMMITTED,
            new ApiVersions()
        );
        this.subscriptions.setRebalanceListener(new RecordingListener(), new MockConsumer<>("earliest"));
    }

    /**
     * A clock that fails on a sleep: the calls into the coordinator run with expired timers, so
     * a sleep longer than zero means that the model blocks where it should resume on a later step.
     */
    private static final class BlockingSleepDetector implements Time {
        private final Time time;

        BlockingSleepDetector(Time time) {
            this.time = time;
        }

        @Override
        public long milliseconds() {
            return time.milliseconds();
        }

        @Override
        public long nanoseconds() {
            return time.nanoseconds();
        }

        @Override
        public void sleep(long ms) {
            if (ms > 0) throw new IllegalStateException("The consumer blocks for " + ms + " ms");
        }

        @Override
        public void waitObject(Object obj, Supplier<Boolean> condition, long deadlineMs) {
            throw new IllegalStateException("The consumer blocks on an object");
        }
    }

    private final class RecordingListener implements RebalanceListener {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
            released("onPartitionsRevoked", partitions);
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
            ownedByCallbacks.addAll(partitions);
            hooks.onCallback(SimClassicConsumer.this, "onPartitionsAssigned", Set.copyOf(partitions));
            runCallback("onPartitionsAssigned");
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
            released("onPartitionsLost", partitions);
        }

        private void released(String method, Collection<TopicPartition> partitions) {
            runCallback(method);
            Set<TopicPartition> released = new LinkedHashSet<>(partitions);
            ownedByCallbacks.removeAll(released);
            hooks.onCallback(SimClassicConsumer.this, method, released);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Heartbeat thread.
    // ---------------------------------------------------------------------------------------------

    @Override
    public String protocol() {
        return "classic";
    }

    /**
     * Runs the loop of the heartbeat thread of AbstractCoordinator until it waits.
     */
    @Override
    public long backgroundThreadRunOnce() {
        BaseHeartbeatThread thread = coordinator.heartbeatThread();
        if (closed || thread == null || thread.isClosed()) return Long.MAX_VALUE;
        try {
            // An iteration either waits or changes the state that the next one checks.
            for (int i = 0; i < 10; i++) {
                if (!thread.isEnabled()) return Long.MAX_VALUE;
                // We do not need to heartbeat if we are not part of a group yet, or if the thread
                // already failed.
                if (coordinator.state.hasNotJoinedGroup() || thread.isFailed()) {
                    thread.disable();
                    continue;
                }
                networkClient.pollNoWakeup();
                long now = time.milliseconds();
                Heartbeat heartbeat = coordinator.heartbeat();
                if (coordinator.coordinatorUnknown()) {
                    coordinator.ensureCoordinatorReadyAsync();
                    return retryBackoffMs;
                } else if (heartbeat.sessionTimeoutExpired(now)) {
                    coordinator.markCoordinatorUnknown("session timed out without receiving a heartbeat response");
                } else if (heartbeat.pollTimeoutExpired(now)) {
                    coordinator.handlePollTimeoutExpiry();
                } else if (!heartbeat.shouldHeartbeat(now)) {
                    return retryBackoffMs;
                } else {
                    heartbeat.sentHeartbeat(now);
                    RequestFuture<Void> future = coordinator.sendHeartbeatRequest();
                    future.addListener(new RequestFutureListener<>() {
                        @Override
                        public void onSuccess(Void value) {
                            heartbeat.receiveHeartbeat();
                        }

                        @Override
                        public void onFailure(RuntimeException e) {
                            if (e instanceof RebalanceInProgressException) {
                                heartbeat.receiveHeartbeat();
                            } else if (e instanceof FencedInstanceIdException) {
                                thread.setFailureCause(e);
                            } else {
                                heartbeat.failHeartbeat();
                                hooks.wakeupNetworkThread(SimClassicConsumer.this);
                            }
                        }
                    });
                }
            }
            return retryBackoffMs;
        } catch (AuthenticationException e) {
            thread.setFailureCause(e);
            coordinator.requestRejoin("authentication error in heartbeat thread");
        } catch (GroupAuthorizationException e) {
            thread.setFailureCause(e);
        } catch (RuntimeException e) {
            thread.setFailureCause(e);
        }
        thread.close();
        return Long.MAX_VALUE;
    }

    /**
     * The application thread wakes up the heartbeat thread when it polls the coordinator and a
     * heartbeat is due (AbstractCoordinator#pollHeartbeat).
     */
    private void maybeWakeupHeartbeatThread() {
        if (heartbeatThread != null && heartbeatThread.isEnabled() &&
            coordinator.heartbeat().shouldHeartbeat(time.milliseconds())) {
            hooks.wakeupNetworkThread(this);
        }
    }

    @Override
    public MockClient client() {
        return client;
    }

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

    @Override
    public boolean inCall() {
        return operation != null;
    }

    @Override
    public String currentCall() {
        return operation == null ? "none" : operation.description;
    }

    @Override
    public boolean waiting() {
        return waitUntilMs >= 0;
    }

    @Override
    public long wakeupTimeMs() {
        return waitUntilMs;
    }

    @Override
    public void responseArrived() {
        // The application thread blocked in ConsumerNetworkClient#poll returns with the response.
        if (wakeOnResponse) {
            waitUntilMs = -1;
            wakeOnResponse = false;
        }
    }

    /** The call blocks in the network client until the time or until a response arrives. */
    private void blockInPoll(long untilMs) {
        waitUntilMs = untilMs;
        wakeOnResponse = true;
    }

    /** The call blocks until the time, e.g. in a callback or a backoff. */
    private void sleepUntil(long untilMs) {
        waitUntilMs = untilMs;
        wakeOnResponse = false;
    }

    @Override
    public boolean applicationThreadStep() {
        if (closed && operation == null) return true;
        if (waitUntilMs >= 0) {
            if (time.milliseconds() < waitUntilMs) return false;
            waitUntilMs = -1;
            wakeOnResponse = false;
        }
        if (operation == null) return true;
        boolean returned = operation.step();
        maybeWakeupHeartbeatThread();
        if (returned) operation = null;
        return returned;
    }

    private void start(Operation op) {
        if (operation != null) throw new IllegalStateException("Call " + operation.description + " in progress");
        if (closed) throw new IllegalStateException("Closed");
        operation = op;
    }

    /**
     * consumer.subscribe(topics): ClassicKafkaConsumer#subscribeInternal.
     */
    @Override
    public void subscribe(Set<String> topics) {
        // A subscription to no topics is an unsubscription.
        if (topics.isEmpty()) {
            unsubscribe();
            return;
        }
        start(new Operation("subscribe" + new TreeSet<>(topics)) {
            @Override
            boolean step() {
                if (subscriptions.subscribe(new HashSet<>(topics))) metadata.requestUpdateForNewTopics();
                return true;
            }
        });
    }

    /**
     * consumer.subscribe(pattern): ClassicKafkaConsumer#subscribeInternal(Pattern, ...). The
     * coordinator matches the pattern against the topics of the metadata when the metadata
     * changes.
     */
    @Override
    public void subscribe(Pattern pattern) {
        start(new Operation("subscribe(" + pattern + ")") {
            @Override
            boolean step() {
                subscriptions.subscribe(pattern);
                coordinator.updatePatternSubscription(metadata.fetch());
                metadata.requestUpdateForNewTopics();
                return true;
            }
        });
    }

    /**
     * consumer.poll(timeout): ClassicKafkaConsumer#poll, the iterations of its loop until the
     * timeout. The poll returns no records, but the positions of the fetchable partitions move
     * forward as if the records were consumed.
     */
    @Override
    public void poll(long timeoutMs) {
        long deadlineMs = time.milliseconds() + timeoutMs;
        start(new Operation("poll(" + timeoutMs + ")") {
            boolean firstPass = true;

            @Override
            boolean step() {
                if (coordinatorCall == null) {
                    if (!firstPass && time.milliseconds() >= deadlineMs) {
                        consumeRecords();
                        return true;
                    }
                    firstPass = false;
                }
                // updateAssignmentMetadataIfNeeded(timer, false), then pollForFetches. The
                // rebalance callbacks run during a rebalance.
                boolean returned = callCoordinator(() -> {
                    if (coordinator.poll(time.timer(0), false)) updateFetchPositions();
                    networkClient.poll(time.timer(0));
                }, coordinator::rejoinNeededOrPending);
                if (!returned) return false;
                if (coordinatorCallThrew("poll")) return true;
                long now = time.milliseconds();
                if (now >= deadlineMs) {
                    consumeRecords();
                    return true;
                }
                waitForNextPass(now, deadlineMs);
                return false;
            }
        });
    }

    /**
     * Where the loop of ClassicKafkaConsumer#poll blocks before its next pass.
     */
    private void waitForNextPass(long now, long deadlineMs) {
        long pollTimeoutMs = deadlineMs - now;
        if (coordinator.coordinatorUnknown()) {
            // ensureCoordinatorReady blocks until the FindCoordinator response arrives,
            // then sleeps for the backoff after a failure.
            pollTimeoutMs = Math.min(pollTimeoutMs, retryBackoffMs);
            if (client.requests().stream().noneMatch(r -> r.apiKey() == ApiKeys.FIND_COORDINATOR)) {
                sleepUntil(now + Math.max(1, pollTimeoutMs));
                return;
            }
        } else {
            // pollForFetches blocks until the next heartbeat or auto-commit is due, or
            // until a response arrives.
            pollTimeoutMs = Math.min(pollTimeoutMs, coordinator.timeToNextPoll(now));
        }
        if (!cachedSubscriptionHasAllFetchPositions) pollTimeoutMs = Math.min(pollTimeoutMs, retryBackoffMs);
        // The real thread spins until the heartbeat thread sends a due heartbeat; the
        // model waits for at least a millisecond.
        blockInPoll(now + Math.max(1, pollTimeoutMs));
    }

    /**
     * Takes the error of the coordinator call that returned: a KafkaException, or the
     * IllegalStateException of an assignment that the consumer cannot read, is thrown to the
     * application, any other error to the simulation.
     *
     * @return True if the call threw.
     */
    private boolean coordinatorCallThrew(String call) {
        RuntimeException error = coordinatorCallError;
        coordinatorCallError = null;
        if (error == null) return false;
        if (error instanceof KafkaException || isUnreadableAssignment(error)) {
            recordError(call, error);
            return true;
        }
        throw error;
    }

    /**
     * @return True if the error is the one of ConsumerCoordinator#onJoinComplete for an
     *         assignment too short to read, e.g. the empty assignment of a member that the leader
     *         left out.
     */
    private static boolean isUnreadableAssignment(RuntimeException error) {
        return error instanceof IllegalStateException &&
            String.valueOf(error.getMessage()).startsWith("There are insufficient bytes available to read assignment");
    }

    /**
     * ClassicKafkaConsumer#updateFetchPositions with an expired timer.
     */
    private void updateFetchPositions() {
        offsetFetcher.validatePositionsIfNeeded();
        cachedSubscriptionHasAllFetchPositions = subscriptions.hasAllFetchPositions();
        if (cachedSubscriptionHasAllFetchPositions) return;
        if (!coordinator.initWithCommittedOffsetsIfNeeded(time.timer(0))) return;
        subscriptions.resetInitializingPositions();
        offsetFetcher.resetPositionsIfNeeded();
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
     * ConsumerCoordinator#commitOffsetsSync: commits until it succeeds, fails with an error that
     * is not retriable, or times out.
     */
    private final class SyncCommit {
        final Map<TopicPartition, OffsetAndMetadata> offsets;
        final long deadlineMs;
        RequestFuture<Void> future;
        Throwable error;
        boolean done;

        SyncCommit(Map<TopicPartition, OffsetAndMetadata> offsets, long deadlineMs) {
            this.offsets = offsets;
            this.deadlineMs = deadlineMs;
        }

        /** Runs one step, returns true when the commit is done. */
        boolean step() {
            long now = time.milliseconds();
            try {
                if (future == null) {
                    coordinator.invokeCompletedOffsetCommitCallbacks();
                    if (offsets.isEmpty()) return finish(null);
                    if (coordinator.coordinatorUnknown() && !coordinator.ensureCoordinatorReady(time.timer(0))) {
                        return now >= deadlineMs ? finish(new TimeoutException("Timeout expired before committing " + offsets)) :
                            backoff(now);
                    }
                    future = coordinator.commitOffsetsAsync(offsets, (committed, exception) -> { });
                    if (future == null) return backoff(now);
                }
                networkClient.poll(time.timer(0));
                if (!future.isDone()) {
                    if (now >= deadlineMs) return finish(new TimeoutException("Timeout expired before committing " + offsets));
                    blockInPoll(deadlineMs);
                    return false;
                }
                coordinator.invokeCompletedOffsetCommitCallbacks();
                if (future.succeeded()) return finish(null);
                if (!future.isRetriable()) return finish(future.exception());
                future = null;
                if (now >= deadlineMs) return finish(new TimeoutException("Timeout expired before committing " + offsets));
                return backoff(now);
            } catch (KafkaException e) {
                return finish(e);
            }
        }

        private boolean backoff(long now) {
            sleepUntil(Math.min(deadlineMs, now + retryBackoffMs));
            return false;
        }

        private boolean finish(Throwable error) {
            this.error = error;
            this.done = true;
            return true;
        }
    }

    /**
     * consumer.commitSync() or consumer.commitSync(offsets): ClassicKafkaConsumer#commitSync.
     */
    @Override
    public void commitSync(Optional<Map<TopicPartition, OffsetAndMetadata>> offsets, long timeoutMs) {
        String call = offsets.isPresent() ? "commitSync(" + offsets.get() + ")" : "commitSync()";
        start(new Operation(call) {
            SyncCommit commit;

            @Override
            boolean step() {
                if (commit == null) {
                    commit = new SyncCommit(new HashMap<>(offsets.orElseGet(subscriptions::allConsumed)), time.milliseconds() + timeoutMs);
                }
                if (!commit.step()) return false;
                hooks.onCommitCompleted(SimClassicConsumer.this, "commitSync", commit.offsets, commit.error);
                return true;
            }
        });
    }

    /**
     * consumer.commitAsync() or consumer.commitAsync(offsets, callback): ClassicKafkaConsumer#commitAsync.
     * The result is reported when the callback runs, in a later call.
     */
    @Override
    public void commitAsync(Optional<Map<TopicPartition, OffsetAndMetadata>> offsets) {
        String call = offsets.isPresent() ? "commitAsync(" + offsets.get() + ")" : "commitAsync()";
        start(new Operation(call) {
            @Override
            boolean step() {
                Map<TopicPartition, OffsetAndMetadata> committed = new HashMap<>(offsets.orElseGet(subscriptions::allConsumed));
                try {
                    coordinator.commitOffsetsAsync(committed, (result, exception) ->
                        hooks.onCommitCompleted(SimClassicConsumer.this, "commitAsync", committed, exception));
                } catch (KafkaException e) {
                    recordError("commitAsync", e);
                }
                return true;
            }
        });
    }

    /**
     * consumer.unsubscribe(): ClassicKafkaConsumer#unsubscribe.
     */
    @Override
    public void unsubscribe() {
        start(new Operation("unsubscribe") {
            @Override
            boolean step() {
                boolean returned = callCoordinator(() -> {
                    coordinator.onLeavePrepare();
                    coordinator.maybeLeaveGroup(CloseOptions.GroupMembershipOperation.DEFAULT, "the consumer unsubscribed from all topics");
                }, SimClassicConsumer.this::holdsPartitions);
                if (!returned) return false;
                coordinatorCallThrew("unsubscribe");
                subscriptions.unsubscribe();
                return true;
            }
        });
    }

    /**
     * consumer.close(): the group part of ClassicKafkaConsumer#close, which is
     * ConsumerCoordinator#close: the auto-commit, then the heartbeat thread stops, the rebalance
     * callback runs, the member leaves the group, and the consumer waits for the requests in
     * flight to the coordinator.
     */
    @Override
    public void close(CloseOptions.GroupMembershipOperation membershipOperation, long timeoutMs) {
        start(new Operation("close(" + membershipOperation + ")") {
            int phase;
            long deadlineMs;
            SyncCommit autoCommit;

            @Override
            boolean step() {
                if (phase == 0) {
                    deadlineMs = time.milliseconds() + timeoutMs;
                    networkClient.disableWakeups();
                    phase = 1;
                    if (autoCommitEnabled) autoCommit = new SyncCommit(subscriptions.allConsumed(), deadlineMs);
                }
                if (phase == 1) {
                    // maybeAutoCommitOffsetsSync logs the errors.
                    if (autoCommit != null && !autoCommit.step()) return false;
                    phase = 2;
                    if (heartbeatThread != null) heartbeatThread.close();
                }
                if (phase == 2) {
                    boolean returned = callCoordinator(() -> {
                        coordinator.onLeavePrepare();
                        coordinator.maybeLeaveGroup(membershipOperation, "the consumer is being closed");
                    }, SimClassicConsumer.this::holdsPartitions);
                    if (!returned) return false;
                    // ClassicKafkaConsumer#close swallows the errors.
                    if (coordinatorCallThrew("close")) errors.clear();
                    phase = 3;
                }
                if (!awaitPendingRequests(deadlineMs)) return false;
                closed = true;
                return true;
            }
        });
    }

    /**
     * AbstractCoordinator#close waits for the requests in flight to the coordinator.
     *
     * @return True when there are none or the time is up.
     */
    private boolean awaitPendingRequests(long deadlineMs) {
        Node node = coordinator.checkAndGetCoordinator();
        networkClient.poll(time.timer(0));
        if (node != null && networkClient.hasPendingRequests(node) && time.milliseconds() < deadlineMs) {
            blockInPoll(deadlineMs);
            return false;
        }
        return true;
    }

    @Override
    public void crash() {
        closed = true;
        operation = null;
        waitUntilMs = -1;
        shutdown();
    }

    @Override
    public void shutdown() {
        if (coordinatorCall != null && coordinatorCall.thread != null) coordinatorCall.thread.abort();
        coordinatorCall = null;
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

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public String memberId() {
        return coordinator.generation().memberId;
    }

    @Override
    public Optional<String> instanceId() {
        return coordinator.groupMetadata().groupInstanceId();
    }

    /**
     * @return The generation of the member, which is its member epoch in a consumer group.
     */
    @Override
    public int memberEpoch() {
        return coordinator.generation().generationId;
    }

    @Override
    public boolean isStable() {
        return coordinator.state == AbstractCoordinator.MemberState.STABLE;
    }

    /**
     * @return True if the consumer considers itself the leader of its generation, which makes it
     *         rejoin when the metadata of the topics of the group changes.
     */
    public boolean isGroupLeader() {
        return coordinator.isLeader();
    }

    /**
     * @return False: the next poll throws the failure of the heartbeat thread and starts a new one.
     */
    @Override
    public boolean isFatal() {
        return false;
    }

    @Override
    public String stateName() {
        return coordinator.state.toString();
    }

    @Override
    public Set<TopicPartition> assignedPartitions() {
        return subscriptions.assignedPartitions();
    }

    @Override
    public Set<TopicPartition> ownedByCallbacks() {
        return Set.copyOf(ownedByCallbacks);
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

    @Override
    public List<String> drainErrors() {
        List<String> drained = List.copyOf(errors);
        errors.clear();
        return drained;
    }

    @Override
    public String networkState() {
        Node node = coordinator.checkAndGetCoordinator();
        return "coordinator=" + (node == null ? "none" : node.idString()) + " inflight=" + client.requests().size() +
            " pending=" + networkClient.pendingRequestCount() + " call=" + currentCall() + " waiting=" + waiting() +
            " heartbeat=" + (heartbeatThread == null ? "none" : heartbeatThread.isEnabled() ? "enabled" : "disabled");
    }

    @Override
    public String toString() {
        String memberId = memberId();
        SortedSet<String> assigned = assignedPartitions().stream().map(TopicPartition::toString)
            .collect(Collectors.toCollection(TreeSet::new));
        return name + "(" + (memberId.length() > 4 ? memberId.substring(memberId.length() - 4) : memberId) +
            ", generation=" + memberEpoch() + ", " + stateName() + ", assigned=" + assigned + ", owned=" + ownedByCallbacks + ")";
    }
}
