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

import org.apache.kafka.common.Uuid;

import com.google.common.base.Ticker;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Verifies bounded, expiring, get-once partition handoff staging. */
@Tag("S3Unit")
public class PartitionHandoffCacheTest {

    /**
     * Given an admitted handoff, lookup consumes the exact identity once.
     */
    @Test
    public void testTakeConsumesExactIdentityOnce() {
        PartitionHandoffCache cache = cache(1024, Ticker.systemTicker());
        PartitionHandoff handoff = handoff(0, 10, 8);

        assertTrue(cache.putAll(List.of(handoff)));
        assertEquals(Optional.of(handoff), cache.take(handoff.key()));
        assertEquals(Optional.empty(), cache.take(handoff.key()));
        assertEquals(Optional.empty(), cache.take(new PartitionHandoff.Key(
            handoff.topicId(), handoff.partitionId(), handoff.endOffset() + 1)));
    }

    /**
     * Given an entry older than thirty seconds, lookup misses and consumes no stale state.
     */
    @Test
    public void testEntryExpiresAfterWrite() {
        TestTicker ticker = new TestTicker();
        PartitionHandoffCache cache = cache(1024, ticker);
        PartitionHandoff handoff = handoff(0, 10, 8);
        assertTrue(cache.putAll(List.of(handoff)));

        ticker.advance(30, TimeUnit.SECONDS);

        PartitionHandoffCache.TakeResult result = cache.takeResult(handoff.key());
        assertEquals(Optional.empty(), result.handoff());
        assertEquals(FastReassignmentObservability.FallbackReason.CACHE_EXPIRED, result.reason());
    }

    /**
     * Given admitted handoffs exceed the cache weight over time, the older entry is evicted.
     */
    @Test
    public void testWeightedCacheEvictsOlderEntry() {
        PartitionHandoff first = handoff(0, 10, 40);
        PartitionHandoff second = handoff(1, 20, 40);
        PartitionHandoffCache cache = cache(first.encodedSize() + second.encodedSize() - 1, Ticker.systemTicker());

        assertTrue(cache.putAll(List.of(first)));
        assertTrue(cache.putAll(List.of(second)));

        PartitionHandoffCache.TakeResult result = cache.takeResult(first.key());
        assertEquals(Optional.empty(), result.handoff());
        assertEquals(FastReassignmentObservability.FallbackReason.CACHE_SIZE_EVICTED, result.reason());
        assertEquals(Optional.of(second), cache.take(second.key()));
    }

    /**
     * Given no matching entry was ever staged, lookup reports a stable ordinary-miss reason.
     */
    @Test
    public void testAbsentEntryReportsCacheMiss() {
        PartitionHandoff handoff = handoff(0, 10, 8);
        PartitionHandoffCache.TakeResult result = cache(1024, Ticker.systemTicker()).takeResult(handoff.key());

        assertEquals(Optional.empty(), result.handoff());
        assertEquals(FastReassignmentObservability.FallbackReason.CACHE_MISS, result.reason());
    }

    /**
     * Given a batch whose total weight cannot fit, admission rejects all entries and preserves existing state.
     */
    @Test
    public void testWholeBatchAdmissionRejectsWithoutPartialStaging() {
        PartitionHandoff existing = handoff(0, 10, 8);
        PartitionHandoff first = handoff(1, 20, 40);
        PartitionHandoff second = handoff(2, 30, 40);
        PartitionHandoffCache cache = cache(first.encodedSize() + second.encodedSize() - 1, Ticker.systemTicker());
        assertTrue(cache.putAll(List.of(existing)));

        assertFalse(cache.putAll(List.of(first, second)));

        assertEquals(Optional.of(existing), cache.take(existing.key()));
        assertEquals(Optional.empty(), cache.take(first.key()));
        assertEquals(Optional.empty(), cache.take(second.key()));
    }

    private static PartitionHandoffCache cache(long maximumWeight, Ticker ticker) {
        return new PartitionHandoffCache(maximumWeight, Duration.ofSeconds(30), ticker);
    }

    private static PartitionHandoff handoff(int partitionId, long endOffset, int valueSize) {
        return new PartitionHandoff(
            Uuid.fromString("FbrrdcfRQbqRKTp9h7B1YQ"),
            partitionId,
            new MetaStreamHandoff(endOffset, List.of(
                new MetaStreamHandoffRecord(3, ByteBuffer.wrap(new byte[valueSize])))));
    }

    private static final class TestTicker extends Ticker {
        private final AtomicLong nanos = new AtomicLong();

        @Override
        public long read() {
            return nanos.get();
        }

        private void advance(long duration, TimeUnit unit) {
            nanos.addAndGet(unit.toNanos(duration));
        }
    }
}
