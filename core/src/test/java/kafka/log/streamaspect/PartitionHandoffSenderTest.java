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
import org.apache.kafka.common.message.AutomqPreparePartitionHandoffResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.s3.AutomqPreparePartitionHandoffRequest;
import org.apache.kafka.common.requests.s3.AutomqPreparePartitionHandoffResponse;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Delayed;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Verifies partition handoff batching, timeout, and one-attempt sender behavior. */
@Tag("S3Unit")
public class PartitionHandoffSenderTest {

    /**
     * Given an exactly valid encoded body and an oversized handoff, only the valid handoff is prepared.
     */
    @Test
    public void testExactSizeBoundaryAndOversizedFallback() {
        PartitionHandoff handoff = handoff(0, 32);
        int exactSize = PartitionHandoffSender.encodedRequestBodySize(List.of(handoff));
        ManualScheduler scheduler = new ManualScheduler();
        CapturingNetwork network = new CapturingNetwork();
        PartitionHandoffSender exactSender = new PartitionHandoffSender(network, scheduler, exactSize, 100);

        CompletableFuture<Void> exact = exactSender.send(node(1), handoff);
        assertEquals(1, network.requests.size());
        network.succeed(0);
        exact.join();

        CapturingNetwork oversizedNetwork = new CapturingNetwork();
        PartitionHandoffSender oversizedSender = new PartitionHandoffSender(
            oversizedNetwork, scheduler, exactSize - 1, 100);
        CompletableFuture<Void> oversized = oversizedSender.send(node(1), handoff);

        assertFailureReason(oversized, PartitionHandoffSendException.Reason.HANDOFF_TOO_LARGE);
        assertEquals(0, oversizedNetwork.requests.size());
    }

    /**
     * Given an oversized handoff, the observable prepare contract reports the stable size reason without sending.
     */
    @Test
    public void testOversizedPrepareReportsStableReason() {
        PartitionHandoff handoff = handoff(0, 32);
        CapturingNetwork network = new CapturingNetwork();
        PartitionHandoffSender sender = new PartitionHandoffSender(
            network, new ManualScheduler(), PartitionHandoffSender.encodedRequestBodySize(List.of(handoff)) - 1, 100);

        assertFailureReason(sender.send(node(1), handoff),
            PartitionHandoffSendException.Reason.HANDOFF_TOO_LARGE);
        assertEquals(0, network.requests.size());
    }

    /**
     * Given two handoffs for one target within the fixed linger, the sender emits one size-only batch.
     */
    @Test
    public void testOneMillisecondLingerBatchesSameTarget() {
        ManualScheduler scheduler = new ManualScheduler();
        CapturingNetwork network = new CapturingNetwork();
        PartitionHandoff first = handoff(0, 16);
        PartitionHandoff second = handoff(1, 16);
        int maximumSize = PartitionHandoffSender.encodedRequestBodySize(List.of(first, second));
        PartitionHandoffSender sender = new PartitionHandoffSender(network, scheduler, maximumSize + 1, 100);

        CompletableFuture<Void> firstResult = sender.send(node(1), first);
        CompletableFuture<Void> secondResult = sender.send(node(1), second);
        assertEquals(0, network.requests.size());

        scheduler.runNext(1, TimeUnit.MILLISECONDS);

        assertEquals(1, network.requests.size());
        assertEquals(2, network.requests.get(0).data().handoffs().size());
        network.succeed(0);
        firstResult.join();
        secondResult.join();
    }

    /**
     * Given enough handoffs to grow the compact-array prefix, batching still uses the exact encoded size without a count cap.
     */
    @Test
    public void testEncodedSizeAcrossCompactArrayBoundary() {
        ManualScheduler scheduler = new ManualScheduler();
        CapturingNetwork network = new CapturingNetwork();
        List<PartitionHandoff> handoffs = new ArrayList<>();
        for (int partitionId = 0; partitionId < 128; partitionId++) {
            handoffs.add(handoff(partitionId, 1));
        }
        int exactSize = PartitionHandoffSender.encodedRequestBodySize(handoffs);
        PartitionHandoffSender sender = new PartitionHandoffSender(network, scheduler, exactSize, 100);
        List<CompletableFuture<Void>> results = handoffs.stream()
            .map(handoff -> sender.send(node(1), handoff))
            .toList();

        assertEquals(1, network.requests.size());
        assertEquals(128, network.requests.get(0).data().handoffs().size());
        network.succeed(0);
        results.forEach(CompletableFuture::join);
    }

    /**
     * Given size-split batches for one target, the next request waits for the prior whole-request outcome.
     */
    @Test
    public void testSizeSplitKeepsOneInflightPerTarget() {
        ManualScheduler scheduler = new ManualScheduler();
        CapturingNetwork network = new CapturingNetwork();
        PartitionHandoff first = handoff(0, 16);
        PartitionHandoff second = handoff(1, 16);
        int oneHandoffSize = PartitionHandoffSender.encodedRequestBodySize(List.of(first));
        PartitionHandoffSender sender = new PartitionHandoffSender(network, scheduler, oneHandoffSize, 100);

        CompletableFuture<Void> firstResult = sender.send(node(1), first);
        CompletableFuture<Void> secondResult = sender.send(node(1), second);
        assertEquals(1, network.requests.size());

        network.succeed(0);

        firstResult.join();
        assertEquals(2, network.requests.size());
        network.succeed(1);
        secondResult.join();
    }

    /**
     * Given one target is awaiting a response, a different target still sends independently.
     */
    @Test
    public void testDifferentTargetsProgressIndependently() {
        ManualScheduler scheduler = new ManualScheduler();
        CapturingNetwork network = new CapturingNetwork();
        PartitionHandoff handoff = handoff(0, 16);
        int exactSize = PartitionHandoffSender.encodedRequestBodySize(List.of(handoff));
        PartitionHandoffSender sender = new PartitionHandoffSender(network, scheduler, exactSize, 100);

        sender.send(node(1), handoff);
        sender.send(node(2), handoff(1, 16));

        assertEquals(List.of(1, 2), network.targetIds());
    }

    /**
     * Given a whole-request error, every handoff in that request falls back together.
     */
    @Test
    public void testWholeRequestFailureCompletesEntireBatch() {
        ManualScheduler scheduler = new ManualScheduler();
        CapturingNetwork network = new CapturingNetwork();
        PartitionHandoffSender sender = new PartitionHandoffSender(network, scheduler, 1024, 100);

        CompletableFuture<Void> first = sender.send(node(1), handoff(0, 16));
        CompletableFuture<Void> second = sender.send(node(1), handoff(1, 16));
        scheduler.runNext(1, TimeUnit.MILLISECONDS);
        network.fail(0, Errors.BROKER_NOT_AVAILABLE);

        assertFailureReason(first, PartitionHandoffSendException.Reason.SEND_FAILURE);
        assertFailureReason(second, PartitionHandoffSendException.Reason.SEND_FAILURE);
    }

    /**
     * Given the target response is lost, the independent timeout falls back without an application retry.
     */
    @Test
    public void testResponseLossQuarantinesTargetUntilRequestSettlesWithoutRetry() {
        ManualScheduler scheduler = new ManualScheduler();
        CapturingNetwork network = new CapturingNetwork();
        PartitionHandoff firstHandoff = handoff(0, 16);
        int exactSize = PartitionHandoffSender.encodedRequestBodySize(List.of(firstHandoff));
        PartitionHandoffSender sender = new PartitionHandoffSender(network, scheduler, exactSize, 100);

        CompletableFuture<Void> first = sender.send(node(1), firstHandoff);
        CompletableFuture<Void> second = sender.send(node(1), handoff(1, 16));
        assertEquals(1, network.requests.size());

        scheduler.runNext(100, TimeUnit.MILLISECONDS);

        assertFailureReason(first, PartitionHandoffSendException.Reason.SEND_TIMEOUT);
        assertFailureReason(second, PartitionHandoffSendException.Reason.SEND_TIMEOUT);
        assertEquals(1, network.requests.size());

        CompletableFuture<Void> afterTimeout = sender.send(node(1), handoff(2, 16));
        assertFailureReason(afterTimeout, PartitionHandoffSendException.Reason.SEND_TIMEOUT);
        assertEquals(1, network.requests.size());

        network.succeed(0);
        assertEquals(1, network.requests.size());

        CompletableFuture<Void> afterRequestSettles = sender.send(node(1), handoff(3, 16));
        assertEquals(2, network.requests.size());
        network.succeed(1);
        afterRequestSettles.join();
    }

    /**
     * Given a target response remains lost through the deadline, the observable prepare contract reports timeout.
     */
    @Test
    public void testResponseLossReportsPrepareTimeout() {
        ManualScheduler scheduler = new ManualScheduler();
        PartitionHandoff handoff = handoff(0, 16);
        PartitionHandoffSender sender = new PartitionHandoffSender(
            new CapturingNetwork(), scheduler, PartitionHandoffSender.encodedRequestBodySize(List.of(handoff)), 100);

        CompletableFuture<Void> result = sender.send(node(1), handoff);
        scheduler.runNext(100, TimeUnit.MILLISECONDS);

        assertFailureReason(result, PartitionHandoffSendException.Reason.SEND_TIMEOUT);
    }

    private static void assertFailureReason(
        CompletableFuture<Void> future,
        PartitionHandoffSendException.Reason reason
    ) {
        CompletionException exception = assertThrows(CompletionException.class, future::join);
        PartitionHandoffSendException failure = assertInstanceOf(
            PartitionHandoffSendException.class, exception.getCause());
        assertEquals(reason, failure.reason());
    }

    private static Node node(int id) {
        return new Node(id, "localhost", 9000 + id);
    }

    private static PartitionHandoff handoff(int partitionId, int valueSize) {
        return new PartitionHandoff(
            Uuid.fromString("FbrrdcfRQbqRKTp9h7B1YQ"),
            partitionId,
            new MetaStreamHandoff(100 + partitionId, List.of(
                new MetaStreamHandoffRecord(3, ByteBuffer.wrap(new byte[valueSize])))));
    }

    private static final class CapturingNetwork implements PartitionHandoffSender.RequestSender {
        private final List<Node> targets = new ArrayList<>();
        private final List<AutomqPreparePartitionHandoffRequest> requests = new ArrayList<>();
        private final List<CompletableFuture<AutomqPreparePartitionHandoffResponse>> responses = new ArrayList<>();

        @Override
        public CompletableFuture<AutomqPreparePartitionHandoffResponse> send(
            Node target,
            AutomqPreparePartitionHandoffRequest.Builder builder
        ) {
            targets.add(target);
            requests.add(builder.build());
            CompletableFuture<AutomqPreparePartitionHandoffResponse> response = new CompletableFuture<>();
            responses.add(response);
            return response;
        }

        private void succeed(int index) {
            complete(index, Errors.NONE);
        }

        private void fail(int index, Errors error) {
            complete(index, error);
        }

        private void complete(int index, Errors error) {
            responses.get(index).complete(new AutomqPreparePartitionHandoffResponse(
                new AutomqPreparePartitionHandoffResponseData().setErrorCode(error.code())));
        }

        private List<Integer> targetIds() {
            return targets.stream().map(Node::id).toList();
        }
    }

    private static final class ManualScheduler extends ScheduledThreadPoolExecutor {
        private final Queue<ScheduledTask> tasks = new ArrayDeque<>();

        private ManualScheduler() {
            super(1);
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            ScheduledTask task = new ScheduledTask(command, unit.toNanos(delay));
            tasks.add(task);
            return task;
        }

        private void runNext(long delay, TimeUnit unit) {
            long expectedDelayNanos = unit.toNanos(delay);
            ScheduledTask task = tasks.stream()
                .filter(candidate -> candidate.delayNanos == expectedDelayNanos && !candidate.cancelled)
                .findFirst()
                .orElseThrow();
            tasks.remove(task);
            task.command.run();
        }
    }

    private static final class ScheduledTask implements ScheduledFuture<Object> {
        private final Runnable command;
        private final long delayNanos;
        private boolean cancelled;

        private ScheduledTask(Runnable command, long delayNanos) {
            this.command = command;
            this.delayNanos = delayNanos;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(delayNanos, TimeUnit.NANOSECONDS);
        }

        @Override
        public int compareTo(Delayed other) {
            return Long.compare(delayNanos, other.getDelay(TimeUnit.NANOSECONDS));
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            cancelled = true;
            return true;
        }

        @Override
        public boolean isCancelled() {
            return cancelled;
        }

        @Override
        public boolean isDone() {
            return cancelled;
        }

        @Override
        public Object get() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Object get(long timeout, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }
    }
}
