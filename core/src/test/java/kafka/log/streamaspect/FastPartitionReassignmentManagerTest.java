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

import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Verifies the manager's prepare, atomic staging, destructive take, and lifecycle cleanup boundary. */
@Tag("S3Unit")
public class FastPartitionReassignmentManagerTest {

    /** Given a whole batch is staged, destructive take returns each exact entry only once. */
    @Test
    public void testStageAndDestructiveTakeThroughManagerBoundary() {
        FastPartitionReassignmentManager manager = new FastPartitionReassignmentManager(null);
        PartitionHandoff first = handoff(0, 10);
        PartitionHandoff second = handoff(1, 20);

        assertTrue(manager.stage(List.of(first, second)));
        assertEquals(first, manager.take(first.key()).handoff().orElseThrow());
        assertTrue(manager.take(first.key()).handoff().isEmpty());
        assertEquals(second, manager.take(second.key()).handoff().orElseThrow());
    }

    /** Given prepare transport fails exceptionally, manager resolves one stable fallback outcome. */
    @Test
    public void testPrepareFailureResolvesToFallback() {
        AtomicInteger attempts = new AtomicInteger();
        FastPartitionReassignmentManager manager = new FastPartitionReassignmentManager((target, handoff) -> {
            attempts.incrementAndGet();
            return CompletableFuture.failedFuture(new IllegalStateException("unavailable"));
        });

        PartitionHandoffPreparer.PrepareResult result = manager.prepare(
            new Node(2, "target", 9092), handoff(0, 10)).join();

        assertEquals(1, attempts.get());
        assertFalse(result.prepared());
        assertEquals(FastReassignmentObservability.FallbackReason.PREPARE_FAILURE, result.fallbackReason());
    }

    /** Given broker lifecycle cleanup runs, staged hints are discarded and the owned scheduler stops. */
    @Test
    public void testCloseDiscardsCacheAndSchedulerResources() {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        FastPartitionReassignmentManager manager = new FastPartitionReassignmentManager(
            null, new PartitionHandoffCache(), null, scheduler);
        PartitionHandoff handoff = handoff(0, 10);
        assertTrue(manager.stage(List.of(handoff)));

        manager.close();

        assertTrue(scheduler.isShutdown());
        assertTrue(manager.take(handoff.key()).handoff().isEmpty());
        assertFalse(manager.stage(List.of(handoff)));
    }

    private static PartitionHandoff handoff(int partitionId, long endOffset) {
        MetaKeyValue keyValue = MetaKeyValue.of("unknown", ByteBuffer.wrap(new byte[] {1, 2, 3}));
        return new PartitionHandoff(Uuid.ZERO_UUID, partitionId, new MetaStreamHandoff(endOffset,
            List.of(new MetaStreamHandoffRecord(endOffset - 1, MetaKeyValue.encode(keyValue)))));
    }
}
