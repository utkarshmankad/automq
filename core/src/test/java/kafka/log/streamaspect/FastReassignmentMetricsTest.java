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
import org.apache.kafka.server.metrics.KafkaYammerMetrics;

import com.yammer.metrics.core.Gauge;
import com.yammer.metrics.core.Histogram;
import com.yammer.metrics.core.Meter;
import com.yammer.metrics.core.Metric;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Verifies the stable broker metrics contract for fast partition reassignment. */
@Tag("S3Unit")
public class FastReassignmentMetricsTest {

    /**
     * Given the observability owner is loaded, operators can discover every stable cache, prepare, fallback, and phase
     * metric through the broker metrics registry.
     */
    @Test
    public void testStableMetricNamesAreRegistered() {
        FastReassignmentMetrics.initialize();

        assertMetric("StagedCacheBytes", Map.of());
        assertMetric("StagedCacheCount", Map.of());
        assertMetric("CacheHitsPerSec", Map.of());
        assertMetric("CacheConsumesPerSec", Map.of());
        assertMetric("CacheMissesPerSec", Map.of());
        assertMetric("CacheExpiriesPerSec", Map.of());
        assertMetric("CacheEvictionsPerSec", Map.of());
        assertMetric("PrepareLatencyMs", Map.of());
        assertMetric("PrepareTimeoutsPerSec", Map.of());
        assertMetric("FallbacksPerSec", Map.of("reason", "cache_miss"));
        for (FastReassignmentMetrics.Phase phase : FastReassignmentMetrics.Phase.values()) {
            assertMetric("PhaseLatencyMs", Map.of("phase", phase.metricValue()));
        }
    }

    /**
     * Given cache state and reassignment outcomes, the public gauges, counters, and histograms expose their values
     * without imposing a latency threshold.
     */
    @Test
    public void testMetricsRecordObservableValuesAndReasons() {
        FastReassignmentMetrics.initialize();
        FastReassignmentMetrics.activateCache(null);
        FastReassignmentMetrics.updateCacheState(123L, 2L);
        FastReassignmentMetrics.recordCacheHit();
        FastReassignmentMetrics.recordCacheConsume();
        FastReassignmentMetrics.recordCacheMiss(FastReassignmentMetrics.FallbackReason.CACHE_MISS);
        FastReassignmentMetrics.recordPrepare(
            PartitionHandoffPreparer.PrepareResult.timeout(), TimeUnit.MILLISECONDS.toNanos(7));
        FastReassignmentMetrics.recordPhase(
            FastReassignmentMetrics.Phase.TOTAL_READINESS, TimeUnit.MILLISECONDS.toNanos(11));

        assertEquals(123L, gauge("StagedCacheBytes").value());
        assertEquals(2L, gauge("StagedCacheCount").value());
        assertTrue(meter("CacheHitsPerSec", Map.of()).count() > 0);
        assertTrue(meter("CacheConsumesPerSec", Map.of()).count() > 0);
        assertTrue(meter("CacheMissesPerSec", Map.of()).count() > 0);
        assertTrue(meter("PrepareTimeoutsPerSec", Map.of()).count() > 0);
        assertTrue(meter("FallbacksPerSec", Map.of("reason", "cache_miss")).count() > 0);
        assertTrue(histogram("PrepareLatencyMs", Map.of()).count() > 0);
        assertTrue(histogram("PhaseLatencyMs", Map.of("phase", "total_readiness")).count() > 0);
    }

    private static void assertMetric(String name, Map<String, String> tags) {
        assertTrue(KafkaYammerMetrics.defaultRegistry().allMetrics().containsKey(metricName(name, tags)),
            () -> "Missing metric " + name + " with tags " + tags);
    }

    @SuppressWarnings("unchecked")
    private static Gauge<Long> gauge(String name) {
        return (Gauge<Long>) metric(name, Map.of());
    }

    private static Meter meter(String name, Map<String, String> tags) {
        return (Meter) metric(name, tags);
    }

    private static Histogram histogram(String name, Map<String, String> tags) {
        return (Histogram) metric(name, tags);
    }

    private static Metric metric(String name, Map<String, String> tags) {
        return KafkaYammerMetrics.defaultRegistry().allMetrics().get(metricName(name, tags));
    }

    private static com.yammer.metrics.core.MetricName metricName(String name, Map<String, String> tags) {
        return new KafkaMetricsGroup(FastReassignmentMetrics.class).metricName(name, tags);
    }
}
