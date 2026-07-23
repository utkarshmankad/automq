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

import org.apache.kafka.server.metrics.KafkaMetricsGroup;

import com.yammer.metrics.core.Histogram;
import com.yammer.metrics.core.Meter;

import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Broker-wide metrics contract for the optional fast partition reassignment handoff.
 * Metrics deliberately use finite phase and reason labels so operators can aggregate them safely. Instruments are
 * registered once for the JVM lifetime; the latest constructed broker-owned {@link PartitionHandoffCache} supplies
 * staged-cache gauges and replaces the prior lifecycle's cache reference. Counters and histograms are cumulative.
 */
public final class FastReassignmentMetrics {
    private static final KafkaMetricsGroup METRICS_GROUP = new KafkaMetricsGroup(FastReassignmentMetrics.class);
    private static final AtomicLong STAGED_CACHE_BYTES = new AtomicLong();
    private static final AtomicLong STAGED_CACHE_COUNT = new AtomicLong();
    private static final AtomicReference<PartitionHandoffCache> ACTIVE_CACHE = new AtomicReference<>();
    private static final Meter CACHE_HITS = meter("CacheHitsPerSec", "hits");
    private static final Meter CACHE_CONSUMES = meter("CacheConsumesPerSec", "consumes");
    private static final Meter CACHE_MISSES = meter("CacheMissesPerSec", "misses");
    private static final Meter CACHE_EXPIRIES = meter("CacheExpiriesPerSec", "expiries");
    private static final Meter CACHE_EVICTIONS = meter("CacheEvictionsPerSec", "evictions");
    private static final Meter PREPARE_TIMEOUTS = meter("PrepareTimeoutsPerSec", "timeouts");
    private static final Histogram PREPARE_LATENCY = METRICS_GROUP.newHistogram("PrepareLatencyMs");
    private static final Map<FallbackReason, Meter> FALLBACKS = new EnumMap<>(FallbackReason.class);
    private static final Map<Phase, Histogram> PHASE_LATENCIES = new EnumMap<>(Phase.class);

    static {
        METRICS_GROUP.newGauge("StagedCacheBytes", () -> refreshedCacheValue(STAGED_CACHE_BYTES));
        METRICS_GROUP.newGauge("StagedCacheCount", () -> refreshedCacheValue(STAGED_CACHE_COUNT));
        for (FallbackReason reason : FallbackReason.values()) {
            if (reason != FallbackReason.NONE) {
                FALLBACKS.put(reason, METRICS_GROUP.newMeter("FallbacksPerSec", "fallbacks", TimeUnit.SECONDS,
                    Map.of("reason", reason.metricValue())));
            }
        }
        for (Phase phase : Phase.values()) {
            PHASE_LATENCIES.put(phase, METRICS_GROUP.newHistogram("PhaseLatencyMs", true,
                Map.of("phase", phase.metricValue())));
        }
    }

    private FastReassignmentMetrics() {
    }

    /** Ensures the stable metrics are registered with the broker registry. */
    public static void initialize() {
        // Static initialization owns registration.
    }

    static void updateCacheState(long bytes, long count) {
        STAGED_CACHE_BYTES.set(bytes);
        STAGED_CACHE_COUNT.set(count);
    }

    static void activateCache(PartitionHandoffCache cache) {
        ACTIVE_CACHE.set(cache);
    }

    static void recordCacheHit() {
        CACHE_HITS.mark();
    }

    static void recordCacheConsume() {
        CACHE_CONSUMES.mark();
    }

    static void recordCacheMiss(FallbackReason reason) {
        CACHE_MISSES.mark();
        recordFallback(reason);
    }

    static void recordCacheRemoval(FallbackReason reason) {
        if (reason == FallbackReason.CACHE_EXPIRED) {
            CACHE_EXPIRIES.mark();
        } else if (reason == FallbackReason.CACHE_SIZE_EVICTED) {
            CACHE_EVICTIONS.mark();
        }
    }

    static void recordPrepare(PartitionHandoffPreparer.PrepareResult result, long durationNanos) {
        PREPARE_LATENCY.update(millis(durationNanos));
        if (result.fallbackReason() == FallbackReason.PREPARE_TIMEOUT) {
            PREPARE_TIMEOUTS.mark();
        }
        recordFallback(result.fallbackReason());
    }

    static void recordFallback(FallbackReason reason) {
        Meter meter = FALLBACKS.get(reason);
        if (meter != null) {
            meter.mark();
        }
    }

    static void recordPhase(Phase phase, long durationNanos) {
        PHASE_LATENCIES.get(phase).update(millis(durationNanos));
    }

    private static long millis(long durationNanos) {
        return Math.max(0L, TimeUnit.NANOSECONDS.toMillis(durationNanos));
    }

    private static long refreshedCacheValue(AtomicLong value) {
        PartitionHandoffCache cache = ACTIVE_CACHE.get();
        if (cache != null) {
            cache.refreshMetrics();
        }
        return value.get();
    }

    private static Meter meter(String name, String eventType) {
        return METRICS_GROUP.newMeter(name, eventType, TimeUnit.SECONDS);
    }

    /** Stable reason labels used by logs and the fallback counter. */
    public enum FallbackReason {
        NONE,
        PREPARE_FAILURE,
        PREPARE_TIMEOUT,
        HANDOFF_TOO_LARGE,
        CACHE_MISS,
        CACHE_EXPIRED,
        CACHE_SIZE_EVICTED,
        REPLAY_FAILURE,
        OBJECT_STORAGE_REPLAY_FAILURE;

        /** Returns the lower-snake-case metric and log value. */
        public String metricValue() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /** Stable timed lifecycle phases. */
    public enum Phase {
        INFLIGHT_DRAIN,
        FREEZE,
        LINGER_PREPARE,
        CONTROLLER_CLOSE,
        META_STREAM_OPEN,
        REPLAY,
        REMAINING_STREAM_OPEN,
        TOTAL_READINESS;

        /** Returns the lower-snake-case metric and log value. */
        public String metricValue() {
            return name().toLowerCase(Locale.ROOT);
        }
    }
}
