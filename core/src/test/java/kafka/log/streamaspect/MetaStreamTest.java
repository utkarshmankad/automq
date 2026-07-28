/*
 * Copyright 2025, AutoMQ HK Limited.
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

import com.automq.stream.DefaultRecordBatch;
import com.automq.stream.api.AppendResult;
import com.automq.stream.api.RecordBatch;
import com.automq.stream.api.Stream;
import com.automq.stream.s3.context.AppendContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Verifies MetaStream freeze, snapshot, and replay lifecycle behavior. */
@Tag("S3Unit")
public class MetaStreamTest {
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    @AfterEach
    public void tearDown() {
        scheduler.shutdownNow();
    }

    /**
     * Given a frozen MetaStream, when append, trim, or compaction is attempted, then each attempt fails visibly.
     */
    @Test
    public void testFrozenMetaStreamRejectsMutations() {
        MetaStream metaStream = ordinaryMetaStream(new MemoryClient.StreamImpl(1L));

        metaStream.freeze().join();

        assertFrozenFailure(() -> metaStream.append(MetaKeyValue.of("key", ByteBuffer.wrap(new byte[] {1}))).join());
        assertFrozenFailure(() -> metaStream.trim(1L).join());
        assertFrozenFailure(() -> metaStream.compact().join());
    }

    /**
     * Given overwritten and unknown metadata keys, when freezing, then the handoff keeps only each latest raw record.
     */
    @Test
    public void testFreezeBuildsLatestKeyValueHandoffWithOriginalRecords() {
        MetaStream metaStream = ordinaryMetaStream(new MemoryClient.StreamImpl(1L));
        MetaKeyValue oldLog = MetaKeyValue.of(MetaStream.LOG_META_KEY, ByteBuffer.wrap(new byte[] {1}));
        MetaKeyValue unknown = MetaKeyValue.of("UNKNOWN_FUTURE_KEY", ByteBuffer.wrap(new byte[] {2, 3}));
        MetaKeyValue latestLog = MetaKeyValue.of(MetaStream.LOG_META_KEY, ByteBuffer.wrap(new byte[] {4, 5, 6}));
        metaStream.append(oldLog).join();
        metaStream.append(unknown).join();
        metaStream.append(latestLog).join();

        MetaStreamHandoff handoff = metaStream.freeze().join();

        assertEquals(3L, handoff.endOffset());
        List<MetaStreamHandoffRecord> records = handoff.records();
        assertEquals(2, records.size());
        assertEquals(1L, records.get(0).baseOffset());
        assertArrayEquals(bytes(MetaKeyValue.encode(unknown)), bytes(records.get(0).encodedMetaKeyValue()));
        assertEquals(2L, records.get(1).baseOffset());
        assertArrayEquals(bytes(MetaKeyValue.encode(latestLog)), bytes(records.get(1).encodedMetaKeyValue()));
    }

    /**
     * Given replayed metadata history, when freezing, then reduction does not rewrite selected offsets or advance end.
     */
    @Test
    public void testFreezeReducesReplayedRecordsWithoutRewritingOffsets() throws Exception {
        MemoryClient.StreamImpl innerStream = new MemoryClient.StreamImpl(1L);
        MetaKeyValue oldA = MetaKeyValue.of("A", ByteBuffer.wrap(new byte[] {1}));
        MetaKeyValue latestB = MetaKeyValue.of("B", ByteBuffer.wrap(new byte[] {2}));
        MetaKeyValue latestA = MetaKeyValue.of("A", ByteBuffer.wrap(new byte[] {3}));
        appendRaw(innerStream, oldA);
        appendRaw(innerStream, latestB);
        appendRaw(innerStream, latestA);
        MetaStream metaStream = ordinaryMetaStream(innerStream);
        metaStream.replay();

        MetaStreamHandoff handoff = metaStream.freeze().join();

        assertEquals(3L, handoff.endOffset());
        assertEquals(2, handoff.records().size());
        assertEquals(1L, handoff.records().get(0).baseOffset());
        assertArrayEquals(bytes(MetaKeyValue.encode(latestB)),
            bytes(handoff.records().get(0).encodedMetaKeyValue()));
        assertEquals(2L, handoff.records().get(1).baseOffset());
        assertArrayEquals(bytes(MetaKeyValue.encode(latestA)),
            bytes(handoff.records().get(1).encodedMetaKeyValue()));
    }

    /**
     * Given a complete handoff with a known and an unknown key, when replay succeeds, then both values are published
     * together and the unknown value remains opaque.
     */
    @Test
    public void testHandoffReplayPublishesCompleteTemporaryState() throws Exception {
        MetaStream metaStream = ordinaryMetaStream(new MemoryClient.StreamImpl(1L));
        ElasticPartitionMeta partitionMeta = new ElasticPartitionMeta(11L, 12L, 13L);
        MetaKeyValue known = MetaKeyValue.of(
            MetaStream.PARTITION_META_KEY, ElasticPartitionMeta.encode(partitionMeta));
        MetaKeyValue unknown = MetaKeyValue.of("UNKNOWN_FUTURE_KEY", ByteBuffer.wrap(new byte[] {7, 8}));
        MetaStreamHandoff handoff = new MetaStreamHandoff(9L, List.of(
            new MetaStreamHandoffRecord(4L, MetaKeyValue.encode(known)),
            new MetaStreamHandoffRecord(8L, MetaKeyValue.encode(unknown))));

        Map<String, Object> replayed = metaStream.replay(handoff);

        ElasticPartitionMeta replayedPartition = (ElasticPartitionMeta) replayed.get(MetaStream.PARTITION_META_KEY);
        assertEquals(11L, replayedPartition.getStartOffset());
        assertEquals(12L, replayedPartition.getCleanerOffset());
        assertEquals(13L, replayedPartition.getRecoverOffset());
        assertArrayEquals(new byte[] {7, 8}, bytes((ByteBuffer) replayed.get("UNKNOWN_FUTURE_KEY")));
        assertTrue(metaStream.get(MetaStream.PARTITION_META_KEY).isPresent());
        assertArrayEquals(new byte[] {7, 8}, bytes(metaStream.get("UNKNOWN_FUTURE_KEY").orElseThrow()));
    }

    /**
     * Given a handoff whose later known value cannot be applied, when replay fails, then no earlier temporary value is
     * published to the formal MetaStream state.
     */
    @Test
    public void testFailedHandoffReplayPublishesNoPartialState() {
        MetaStream metaStream = ordinaryMetaStream(new MemoryClient.StreamImpl(1L));
        MetaKeyValue unknown = MetaKeyValue.of("UNKNOWN_FUTURE_KEY", ByteBuffer.wrap(new byte[] {7, 8}));
        MetaKeyValue invalidPartition = MetaKeyValue.of(
            MetaStream.PARTITION_META_KEY, ByteBuffer.wrap(new byte[] {1, 2, 3}));
        MetaStreamHandoff handoff = new MetaStreamHandoff(2L, List.of(
            new MetaStreamHandoffRecord(0L, MetaKeyValue.encode(unknown)),
            new MetaStreamHandoffRecord(1L, MetaKeyValue.encode(invalidPartition))));

        assertThrows(RuntimeException.class, () -> metaStream.replay(handoff));

        assertTrue(metaStream.get("UNKNOWN_FUTURE_KEY").isEmpty());
        assertTrue(metaStream.get(MetaStream.PARTITION_META_KEY).isEmpty());
    }

    /**
     * Given an admitted append at the freeze boundary, when later mutations race with freeze, then freeze drains only
     * the admitted append and captures its record and end offset together.
     */
    @Test
    public void testFreezeDrainsAdmittedAppendAndRejectsConcurrentMutations() {
        BlockingAppendStream innerStream = new BlockingAppendStream(1L);
        MetaStream metaStream = ordinaryMetaStream(innerStream);
        MetaKeyValue admitted = MetaKeyValue.of("key", ByteBuffer.wrap(new byte[] {7}));
        metaStream.append(admitted);

        CompletableFuture<MetaStreamHandoff> freezeFuture = metaStream.freeze();

        assertFalse(freezeFuture.isDone());
        assertFrozenFailure(() -> metaStream.append(MetaKeyValue.of("late", ByteBuffer.wrap(new byte[] {8}))).join());
        assertFrozenFailure(() -> metaStream.trim(1L).join());
        assertFrozenFailure(() -> metaStream.compact().join());
        innerStream.completeAppend();

        MetaStreamHandoff handoff = freezeFuture.join();
        assertEquals(1L, handoff.endOffset());
        assertEquals(1, handoff.records().size());
        assertEquals(0L, handoff.records().get(0).baseOffset());
        assertArrayEquals(bytes(MetaKeyValue.encode(admitted)),
            bytes(handoff.records().get(0).encodedMetaKeyValue()));
    }

    /**
     * Given an admitted mutation fails during freeze, when freeze is retried, then the failure stays visible and the
     * MetaStream remains terminally non-writable.
     */
    @Test
    public void testFailedFreezeCannotReturnToWritableState() {
        BlockingAppendStream innerStream = new BlockingAppendStream(1L);
        MetaStream metaStream = ordinaryMetaStream(innerStream);
        CompletableFuture<AppendResult> appendFuture =
            metaStream.append(MetaKeyValue.of("key", ByteBuffer.wrap(new byte[] {1})));

        innerStream.failAppend();

        assertThrows(CompletionException.class, appendFuture::join);
        CompletableFuture<MetaStreamHandoff> freezeFuture = metaStream.freeze();
        assertThrows(CompletionException.class, freezeFuture::join);
        assertThrows(CompletionException.class, () -> metaStream.freeze().join());
        assertFrozenFailure(() -> metaStream.append(MetaKeyValue.of("late", ByteBuffer.wrap(new byte[] {2}))).join());
        assertFrozenFailure(() -> metaStream.trim(1L).join());
        assertFrozenFailure(() -> metaStream.compact().join());
    }

    /** A failed inner close remains retryable without repeating the frozen handoff prepare attempt. */
    @Test
    public void testReassignmentCloseRetryReusesPreparedHandoff() {
        FailCloseOnceStream innerStream = new FailCloseOnceStream(1L);
        AtomicInteger prepareAttempts = new AtomicInteger();
        FastPartitionReassignmentManager manager = new FastPartitionReassignmentManager((target, handoff) -> {
            prepareAttempts.incrementAndGet();
            return CompletableFuture.completedFuture(true);
        }, new PartitionHandoffCache(), null, null, (topicId, partitionId) -> new Node(2, "target", 9092));
        MetaStream metaStream = new MetaStream(
            innerStream, scheduler, "test", Uuid.ZERO_UUID, 0, manager);

        assertThrows(CompletionException.class, () -> metaStream.close(true).join());
        metaStream.close(true).join();

        assertEquals(1, prepareAttempts.get());
        assertEquals(2, innerStream.closeAttempts.get());
        assertTrue(metaStream.isFenced());
    }

    private MetaStream ordinaryMetaStream(Stream innerStream) {
        return new MetaStream(innerStream, scheduler, "test", Uuid.ZERO_UUID, -1,
            FastPartitionReassignmentManager.disabled());
    }

    private static void assertFrozenFailure(Runnable operation) {
        CompletionException exception = assertThrows(CompletionException.class, operation::run);
        assertInstanceOf(IllegalStateException.class, exception.getCause());
    }

    private static byte[] bytes(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return bytes;
    }

    private static void appendRaw(MemoryClient.StreamImpl stream, MetaKeyValue keyValue) {
        stream.append(new DefaultRecordBatch(
            1, 0L, Collections.emptyMap(), MetaKeyValue.encode(keyValue))).join();
    }

    private static final class BlockingAppendStream extends MemoryClient.StreamImpl {
        private final AtomicLong nextOffset = new AtomicLong();
        private final CompletableFuture<AppendResult> appendFuture = new CompletableFuture<>();

        private BlockingAppendStream(long streamId) {
            super(streamId);
        }

        @Override
        public long nextOffset() {
            return nextOffset.get();
        }

        @Override
        public synchronized CompletableFuture<AppendResult> append(AppendContext context, RecordBatch recordBatch) {
            long baseOffset = nextOffset.getAndAdd(recordBatch.count());
            return appendFuture.thenApply(nil -> () -> baseOffset);
        }

        private void completeAppend() {
            appendFuture.complete(() -> 0L);
        }

        private void failAppend() {
            appendFuture.completeExceptionally(new IllegalStateException("append failed"));
        }
    }

    private static final class FailCloseOnceStream extends MemoryClient.StreamImpl {
        private final AtomicInteger closeAttempts = new AtomicInteger();

        private FailCloseOnceStream(long streamId) {
            super(streamId);
        }

        @Override
        public CompletableFuture<Void> close() {
            if (closeAttempts.incrementAndGet() == 1) {
                return CompletableFuture.failedFuture(new IllegalStateException("close failed"));
            }
            return CompletableFuture.completedFuture(null);
        }
    }
}
