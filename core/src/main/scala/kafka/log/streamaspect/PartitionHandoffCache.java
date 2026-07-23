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

import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.RemovalCause;
import com.google.common.cache.RemovalNotification;
import com.google.common.cache.Weigher;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * A bounded, expiring target-side staging cache for optional partition handoff hints.
 * Batch admission and destructive lookup are serialized so callers observe all-or-nothing staging. Each broker
 * lifecycle owns one cache; constructing it replaces the broker-wide staged-cache gauge source, and {@link #clear()}
 * discards its process-local contents without unregistering JVM-lifetime metric instruments.
 */
public final class PartitionHandoffCache {
    public static final long DEFAULT_MAXIMUM_WEIGHT = 256L * 1024 * 1024;
    public static final Duration DEFAULT_EXPIRY = Duration.ofSeconds(30);

    private final long maximumWeight;
    private final Cache<PartitionHandoff.Key, PartitionHandoff> cache;
    private final Cache<PartitionHandoff.Key, FastReassignmentMetrics.FallbackReason> recentRemovals;

    /**
     * Creates a cache with the 256 MiB default weight and 30-second expiry after write.
     */
    public PartitionHandoffCache() {
        this(DEFAULT_MAXIMUM_WEIGHT, DEFAULT_EXPIRY, Ticker.systemTicker());
    }

    /**
     * Creates a cache with explicit bounds and clock, primarily for embedding and deterministic expiry tests.
     *
     * @param maximumWeight maximum encoded handoff bytes
     * @param expiry expiry after write
     * @param ticker cache clock
     */
    public PartitionHandoffCache(long maximumWeight, Duration expiry, Ticker ticker) {
        if (maximumWeight <= 0) {
            throw new IllegalArgumentException("maximumWeight must be positive");
        }
        if (expiry.isZero() || expiry.isNegative()) {
            throw new IllegalArgumentException("expiry must be positive");
        }
        this.maximumWeight = maximumWeight;
        this.recentRemovals = CacheBuilder.newBuilder()
            .maximumSize(10_000)
            .expireAfterWrite(expiry.toNanos(), TimeUnit.NANOSECONDS)
            .ticker(ticker)
            .build();
        this.cache = CacheBuilder.newBuilder()
            .concurrencyLevel(1)
            .maximumWeight(maximumWeight)
            .weigher((Weigher<PartitionHandoff.Key, PartitionHandoff>)
                (key, handoff) -> handoff.encodedSize())
            .expireAfterWrite(expiry.toNanos(), TimeUnit.NANOSECONDS)
            .ticker(ticker)
            .removalListener(this::recordRemoval)
            .build();
        FastReassignmentMetrics.activateCache(this);
        updateCacheMetrics();
    }

    /**
     * Stages the entire batch or rejects it without modifying the cache.
     *
     * @param handoffs received handoffs
     * @return true when every unique handoff was staged
     */
    public synchronized boolean putAll(Collection<PartitionHandoff> handoffs) {
        Map<PartitionHandoff.Key, PartitionHandoff> batch = new HashMap<>();
        long batchWeight = 0;
        for (PartitionHandoff handoff : handoffs) {
            if (batch.putIfAbsent(handoff.key(), handoff) != null) {
                return false;
            }
            batchWeight += handoff.encodedSize();
            if (batchWeight > maximumWeight) {
                return false;
            }
        }
        cache.putAll(batch);
        cache.cleanUp();
        if (!cache.asMap().keySet().containsAll(batch.keySet())) {
            cache.invalidateAll(batch.keySet());
            cache.cleanUp();
            updateCacheMetrics();
            return false;
        }
        updateCacheMetrics();
        return true;
    }

    /**
     * Removes and returns the exact handoff entry, if it is still present.
     *
     * @param key exact topic, partition, and handoff-end identity
     * @return the consumed handoff or empty on miss, expiry, or eviction
     */
    public synchronized Optional<PartitionHandoff> take(PartitionHandoff.Key key) {
        return takeResult(key).handoff();
    }

    /**
     * Removes and returns the exact handoff entry together with a stable fallback reason on miss.
     *
     * @param key exact topic, partition, and handoff-end identity
     * @return consumed handoff or the reason it was unavailable
     */
    public synchronized TakeResult takeResult(PartitionHandoff.Key key) {
        PartitionHandoff handoff = cache.getIfPresent(key);
        cache.cleanUp();
        if (handoff != null) {
            cache.invalidate(key);
            cache.cleanUp();
            recentRemovals.invalidate(key);
            FastReassignmentMetrics.recordCacheHit();
            FastReassignmentMetrics.recordCacheConsume();
            updateCacheMetrics();
            return TakeResult.hit(handoff);
        }
        FastReassignmentMetrics.FallbackReason reason = Optional.ofNullable(recentRemovals.asMap().remove(key))
            .orElse(FastReassignmentMetrics.FallbackReason.CACHE_MISS);
        FastReassignmentMetrics.recordCacheMiss(reason);
        updateCacheMetrics();
        return TakeResult.miss(reason);
    }

    /**
     * Discards all process-local hints when the owning broker lifecycle stops.
     */
    public synchronized void clear() {
        cache.invalidateAll();
        cache.cleanUp();
        recentRemovals.invalidateAll();
        updateCacheMetrics();
    }

    private void recordRemoval(RemovalNotification<PartitionHandoff.Key, PartitionHandoff> notification) {
        FastReassignmentMetrics.FallbackReason reason = removalReason(notification.getCause());
        if (reason != null) {
            recentRemovals.put(notification.getKey(), reason);
            FastReassignmentMetrics.recordCacheRemoval(reason);
        }
    }

    private static FastReassignmentMetrics.FallbackReason removalReason(RemovalCause cause) {
        if (cause == RemovalCause.EXPIRED) {
            return FastReassignmentMetrics.FallbackReason.CACHE_EXPIRED;
        }
        if (cause == RemovalCause.SIZE) {
            return FastReassignmentMetrics.FallbackReason.CACHE_SIZE_EVICTED;
        }
        return null;
    }

    private void updateCacheMetrics() {
        long bytes = cache.asMap().values().stream().mapToLong(PartitionHandoff::encodedSize).sum();
        FastReassignmentMetrics.updateCacheState(bytes, cache.size());
    }

    synchronized void refreshMetrics() {
        cache.cleanUp();
        updateCacheMetrics();
    }

    /** Public destructive-lookup result used by the target open path. */
    public static final class TakeResult {
        private final Optional<PartitionHandoff> handoff;
        private final FastReassignmentMetrics.FallbackReason reason;

        private TakeResult(
            Optional<PartitionHandoff> handoff,
            FastReassignmentMetrics.FallbackReason reason
        ) {
            this.handoff = handoff;
            this.reason = reason;
        }

        private static TakeResult hit(PartitionHandoff handoff) {
            return new TakeResult(Optional.of(handoff), FastReassignmentMetrics.FallbackReason.NONE);
        }

        private static TakeResult miss(FastReassignmentMetrics.FallbackReason reason) {
            return new TakeResult(Optional.empty(), reason);
        }

        /** Returns the consumed handoff, if present. */
        public Optional<PartitionHandoff> handoff() {
            return handoff;
        }

        /** Returns {@code NONE} for a hit or the stable fallback reason for a miss. */
        public FastReassignmentMetrics.FallbackReason reason() {
            return reason;
        }
    }
}
