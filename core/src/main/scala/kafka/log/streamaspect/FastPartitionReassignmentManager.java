/*
 * Copyright 2026, AutoMQ HK Limited.
 *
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
package kafka.log.streamaspect;

import kafka.automq.zerozone.AsyncSender;
import kafka.server.KafkaConfig;
import kafka.server.MetadataCache;

import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.UpdateMetadataRequestData.UpdateMetadataPartitionState;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.common.utils.ThreadUtils;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.metadata.BrokerRegistration;

import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

import scala.Option;

/**
 * Owns all process-local fast partition reassignment resources for one broker lifecycle.
 *
 * <p>The manager is the only broker runtime boundary for sending, receiving, and destructively consuming handoff
 * hints. It also owns the sender's network and scheduler resources and discards all ephemeral target state on close.
 * Handoffs remain optional performance hints; every unsuccessful send or take requires metadata-stream fallback by
 * {@link MetaStream}.
 */
public final class FastPartitionReassignmentManager implements AutoCloseable {
    private static final FastPartitionReassignmentManager DISABLED =
        new FastPartitionReassignmentManager(null, new PartitionHandoffCache(), null, null, null);
    private static volatile FastPartitionReassignmentManager instance = DISABLED;

    private final SendOperation sendOperation;
    private final PartitionHandoffCache cache;
    private final AsyncSender networkSender;
    private final ScheduledExecutorService scheduler;
    private final TargetResolver targetResolver;
    private final AtomicBoolean closed = new AtomicBoolean();

    FastPartitionReassignmentManager(
        SendOperation sendOperation,
        PartitionHandoffCache cache,
        AsyncSender networkSender,
        ScheduledExecutorService scheduler,
        TargetResolver targetResolver
    ) {
        this.sendOperation = sendOperation;
        this.cache = cache;
        this.networkSender = networkSender;
        this.scheduler = scheduler;
        this.targetResolver = targetResolver;
    }

    /** Returns the shared inert manager used by MetaStreams outside a broker handoff lifecycle. */
    public static FastPartitionReassignmentManager disabled() {
        return DISABLED;
    }

    /**
     * Initializes the production singleton and all broker-lifecycle handoff resources.
     *
     * @param config broker configuration used for networking and target resolution
     * @param metrics broker metrics registry used by the network sender
     * @param metadataCache current cluster metadata used to resolve the target broker
     * @throws IllegalStateException if the singleton is already initialized
     */
    public static synchronized void initialize(KafkaConfig config, Metrics metrics, MetadataCache metadataCache) {
        if (instance != DISABLED) {
            throw new IllegalStateException("FastPartitionReassignmentManager is already initialized");
        }
        AsyncSender networkSender = new AsyncSender.BrokersAsyncSender(
            config, metrics, "partition_handoff", Time.SYSTEM,
            "AUTOMQ_PARTITION_HANDOFF", new LogContext());
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
            ThreadUtils.createThreadFactory("partition-handoff-scheduler", true));
        PartitionHandoffSender handoffSender = new PartitionHandoffSender(networkSender, scheduler);
        instance = new FastPartitionReassignmentManager(
            handoffSender::send, new PartitionHandoffCache(), networkSender, scheduler,
            (topicId, partitionId) -> resolveTarget(
                metadataCache, config.interBrokerListenerName(), config.nodeId(), topicId, partitionId));
    }

    /** Returns the production singleton, or the inert manager before initialization and after shutdown. */
    public static FastPartitionReassignmentManager instance() {
        return instance;
    }

    /** Detaches and closes the production singleton once for the current broker lifecycle. */
    public static synchronized void shutdown() {
        FastPartitionReassignmentManager current = instance;
        instance = DISABLED;
        current.close();
    }

    /**
     * Derives the current healthy reassignment target and sends one immutable handoff.
     *
     * @param handoff frozen MetaStream state to send when an eligible target exists
     * @return empty for an ordinary close, otherwise the memoizable fast-close outcome
     */
    public CompletableFuture<Optional<PartitionHandoffSendResult>> send(PartitionHandoff handoff) {
        if (closed.get() || sendOperation == null || targetResolver == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        Node target;
        try {
            target = targetResolver.resolve(handoff.key().topicId(), handoff.key().partitionId());
        } catch (RuntimeException exception) {
            target = null;
        }
        if (target == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return sendToTarget(target, handoff).thenApply(Optional::of);
    }

    private CompletableFuture<PartitionHandoffSendResult> sendToTarget(
        Node target,
        PartitionHandoff handoff
    ) {
        try {
            CompletableFuture<PartitionHandoffSendResult> future = sendOperation.send(target, handoff);
            return future == null
                ? CompletableFuture.completedFuture(PartitionHandoffSendResult.failure())
                : future.handle((result, exception) -> exception == null && result != null
                    ? result : PartitionHandoffSendResult.failure());
        } catch (RuntimeException exception) {
            return CompletableFuture.completedFuture(PartitionHandoffSendResult.failure());
        }
    }

    /**
     * Receives a decoded request into the lifecycle-owned cache.
     *
     * @param handoffs complete request contents
     */
    public void receive(Collection<PartitionHandoff> handoffs) {
        if (closed.get()) {
            return;
        }
        cache.putAll(handoffs);
    }

    /**
     * Destructively consumes the exact target handoff.
     *
     * @param key topic, partition, and Controller-authorized MetaStream end offset
     * @return consumed handoff, or empty when metadata-stream replay is required
     */
    public Optional<PartitionHandoff> take(PartitionHandoff.Key key) {
        if (closed.get()) {
            return Optional.empty();
        }
        return cache.take(key);
    }

    /** Clears staged hints and closes lifecycle-owned sender resources once. */
    @Override
    public void close() {
        if (this == DISABLED) {
            return;
        }
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        cache.clear();
        if (networkSender != null) {
            networkSender.close();
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    static Node resolveTarget(
        MetadataCache metadataCache,
        ListenerName listenerName,
        int brokerId,
        Uuid topicId,
        int partitionId
    ) {
        if (metadataCache == null || !metadataCache.autoMQVersion().isFastPartitionReassignmentSupported()) {
            return null;
        }
        String topicName = metadataCache.topicIdsToNames().get(topicId);
        if (topicName == null) {
            return null;
        }
        Option<UpdateMetadataPartitionState> partition = metadataCache.getPartitionInfo(topicName, partitionId);
        if (partition.isEmpty() || partition.get().replicas().size() != 1) {
            return null;
        }
        int targetBrokerId = partition.get().replicas().get(0);
        if (targetBrokerId == brokerId) {
            return null;
        }
        BrokerRegistration registration = metadataCache.getNode(targetBrokerId);
        if (registration == null || registration.fenced() || registration.inControlledShutdown()) {
            return null;
        }
        Option<Node> target = metadataCache.getAliveBrokerNode(targetBrokerId, listenerName);
        return target.isDefined() ? target.get() : null;
    }

    @FunctionalInterface
    interface TargetResolver {
        Node resolve(Uuid topicId, int partitionId);
    }

    @FunctionalInterface
    interface SendOperation {
        CompletableFuture<PartitionHandoffSendResult> send(Node target, PartitionHandoff handoff);
    }

}
