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

import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;

import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntFunction;

/**
 * Owns all process-local fast partition reassignment resources for one broker lifecycle.
 *
 * <p>The manager is the only broker runtime boundary for preparing, atomically staging, and destructively consuming
 * handoff hints. It also owns the sender's network and scheduler resources and discards all ephemeral target state on
 * close. Handoffs remain optional performance hints; every unsuccessful prepare or take requires ObjectStorage
 * fallback by {@link MetaStream}.
 */
public final class FastPartitionReassignmentManager implements AutoCloseable {
    private static final FastPartitionReassignmentManager DISABLED =
        new FastPartitionReassignmentManager(null, new PartitionHandoffCache(), null, null, null);

    private final PartitionHandoffPreparer preparer;
    private final PartitionHandoffCache cache;
    private final AsyncSender networkSender;
    private final ScheduledExecutorService scheduler;
    private final IntFunction<Node> targetResolver;
    private final ConcurrentHashMap<SourceKey, SourceClosePlan> sourceClosePlans = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    /**
     * Creates a manager around a test or embedded prepare boundary and a fresh target cache.
     *
     * @param preparer one-attempt prepare boundary, or {@code null} to force fallback
     */
    public FastPartitionReassignmentManager(PartitionHandoffPreparer preparer) {
        this(preparer, new PartitionHandoffCache(), null, null, null);
    }

    /**
     * Creates a manager with broker-id resolution for source-close handoffs.
     *
     * @param preparer one-attempt prepare boundary
     * @param targetResolver resolves an armed target broker id to its current network node
     */
    public FastPartitionReassignmentManager(
        PartitionHandoffPreparer preparer,
        IntFunction<Node> targetResolver
    ) {
        this(preparer, new PartitionHandoffCache(), null, null, targetResolver);
    }

    FastPartitionReassignmentManager(
        PartitionHandoffPreparer preparer,
        PartitionHandoffCache cache,
        AsyncSender networkSender,
        ScheduledExecutorService scheduler,
        IntFunction<Node> targetResolver
    ) {
        this.preparer = preparer;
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
     * Performs one prepare attempt through the lifecycle-owned sender.
     *
     * @param target healthy reassignment target
     * @param handoff immutable source handoff
     * @return stable prepare outcome; missing or failed transport resolves to fallback
     */
    public CompletableFuture<PartitionHandoffPreparer.PrepareResult> prepare(
        Node target,
        PartitionHandoff handoff
    ) {
        if (closed.get() || preparer == null) {
            return CompletableFuture.completedFuture(PartitionHandoffPreparer.PrepareResult.failure());
        }
        try {
            if (preparer instanceof ObservablePartitionHandoffPreparer) {
                CompletableFuture<PartitionHandoffPreparer.PrepareResult> future =
                    ((ObservablePartitionHandoffPreparer) preparer).prepareOutcome(target, handoff);
                return future == null
                    ? CompletableFuture.completedFuture(PartitionHandoffPreparer.PrepareResult.failure())
                    : future.exceptionally(exception -> PartitionHandoffPreparer.PrepareResult.failure());
            }
            CompletableFuture<Boolean> future = preparer.prepare(target, handoff);
            return future == null
                ? CompletableFuture.completedFuture(PartitionHandoffPreparer.PrepareResult.failure())
                : future.handle((prepared, exception) -> exception == null && Boolean.TRUE.equals(prepared)
                    ? PartitionHandoffPreparer.PrepareResult.success()
                    : PartitionHandoffPreparer.PrepareResult.failure());
        } catch (RuntimeException exception) {
            return CompletableFuture.completedFuture(PartitionHandoffPreparer.PrepareResult.failure());
        }
    }

    /** Arms or replaces the next source close for one partition. */
    public void armSourceClose(Uuid topicId, int partitionId, int targetBrokerId) {
        if (!closed.get()) {
            sourceClosePlans.put(new SourceKey(topicId, partitionId), new SourceClosePlan(targetBrokerId));
        }
    }

    boolean isSourceCloseArmed(Uuid topicId, int partitionId) {
        return !closed.get() && sourceClosePlans.containsKey(new SourceKey(topicId, partitionId));
    }

    /**
     * Destructively consumes an armed source-close plan and performs its single prepare attempt.
     *
     * @return empty for an ordinary close, otherwise the memoizable fast-close outcome
     */
    CompletableFuture<Optional<PartitionHandoffPreparer.PrepareResult>> prepareSourceClose(PartitionHandoff handoff) {
        SourceKey sourceKey = new SourceKey(handoff.key().topicId(), handoff.key().partitionId());
        SourceClosePlan plan = sourceClosePlans.remove(sourceKey);
        if (plan == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        Node target;
        try {
            target = targetResolver == null ? null : targetResolver.apply(plan.targetBrokerId);
        } catch (RuntimeException exception) {
            target = null;
        }
        CompletableFuture<PartitionHandoffPreparer.PrepareResult> prepareFuture = target == null
            ? CompletableFuture.completedFuture(PartitionHandoffPreparer.PrepareResult.failure())
            : prepare(target, handoff);
        return prepareFuture.handle((result, exception) -> {
            PartitionHandoffPreparer.PrepareResult outcome = exception == null && result != null
                ? result : PartitionHandoffPreparer.PrepareResult.failure();
            return Optional.of(outcome);
        });
    }

    /**
     * Atomically stages a whole received request after validating its actual encoded body size.
     *
     * @param handoffs complete request contents
     * @return true only when the whole request was admitted
     */
    public boolean stage(Collection<PartitionHandoff> handoffs) {
        if (closed.get()
            || PartitionHandoffSender.encodedRequestBodySize(handoffs)
                > PartitionHandoffSender.DEFAULT_MAX_REQUEST_BODY_SIZE) {
            return false;
        }
        return cache.putAll(handoffs);
    }

    /**
     * Destructively consumes the exact target handoff.
     *
     * @param key topic, partition, and Controller-authorized MetaStream end offset
     * @return consumed handoff, or empty when ObjectStorage replay is required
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
        sourceClosePlans.clear();
        if (networkSender != null) {
            networkSender.close();
        }
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    private static final class SourceClosePlan {
        private final int targetBrokerId;

        private SourceClosePlan(int targetBrokerId) {
            this.targetBrokerId = targetBrokerId;
        }
    }

    private static final class SourceKey {
        private final Uuid topicId;
        private final int partitionId;

        private SourceKey(Uuid topicId, int partitionId) {
            this.topicId = topicId;
            this.partitionId = partitionId;
        }

        @Override
        public boolean equals(Object object) {
            if (this == object) {
                return true;
            }
            if (!(object instanceof SourceKey)) {
                return false;
            }
            SourceKey that = (SourceKey) object;
            return partitionId == that.partitionId && topicId.equals(that.topicId);
        }

        @Override
        public int hashCode() {
            return 31 * topicId.hashCode() + partitionId;
        }
    }

}
