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
package kafka;

import kafka.log.streamaspect.ElasticLogManager;
import kafka.log.streamaspect.OpenStreamChecker;
import kafka.server.Server;

import org.apache.kafka.common.utils.Exit;
import org.apache.kafka.common.utils.LogCaptureAppender;

import com.automq.stream.api.Client;
import com.automq.stream.s3.Config;
import com.automq.stream.s3.DefaultByteBufSupplier;
import com.automq.stream.s3.S3Storage;
import com.automq.stream.s3.cache.S3BlockCache;
import com.automq.stream.s3.failover.StorageFailureHandler;
import com.automq.stream.s3.model.StreamRecordBatch;
import com.automq.stream.s3.objects.CommitStreamSetObjectResponse;
import com.automq.stream.s3.objects.ObjectManager;
import com.automq.stream.s3.operator.MemoryObjectStorage;
import com.automq.stream.s3.streams.StreamManager;
import com.automq.stream.s3.wal.impl.MemoryWriteAheadLog;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.netty.buffer.Unpooled;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Verifies the whole-process broker shutdown watchdog through the broker lifecycle and exit seams. */
@Tag("S3Unit")
public class KafkaShutdownTest {

    @AfterEach
    public void resetExit() {
        Exit.resetHaltProcedure();
    }

    /**
     * Given broker shutdown never returns, when the whole-process deadline expires, then the broker logs diagnostics
     * and halts without continuing the blocked shutdown path.
     */
    @Test
    public void testShutdownWatchdogDumpsThreadsAndHalts() throws Exception {
        CountDownLatch shutdownEntered = new CountDownLatch(1);
        CountDownLatch releaseShutdown = new CountDownLatch(1);
        CountDownLatch halted = new CountDownLatch(1);
        AtomicInteger haltStatus = new AtomicInteger(-1);
        LogCaptureAppender appender = LogCaptureAppender.createAndRegister();
        Server server = new Server() {
            @Override
            public void startup() {
            }

            @Override
            public void shutdown() {
                shutdownEntered.countDown();
                try {
                    releaseShutdown.await();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public void awaitShutdown() {
            }
        };
        Exit.setHaltProcedure((status, message) -> {
            haltStatus.set(status);
            halted.countDown();
            throw new IllegalStateException("halt intercepted");
        });
        Thread shutdownThread = new Thread(
            () -> Kafka$.MODULE$.shutdown(server, Duration.ofMillis(50)), "blocked-broker-shutdown");

        try {
            shutdownThread.start();
            assertTrue(shutdownEntered.await(1, TimeUnit.SECONDS));
            assertTrue(halted.await(5, TimeUnit.SECONDS));
            assertEquals(1, haltStatus.get());
            assertTrue(appender.getEvents().stream().anyMatch(event -> event.getLevel().equals("ERROR")
                && event.getMessage().contains("Broker shutdown timed out")
                && event.getMessage().contains("blocked-broker-shutdown")));
        } finally {
            releaseShutdown.countDown();
            shutdownThread.join(TimeUnit.SECONDS.toMillis(5));
            appender.close();
        }
    }

    /**
     * Given broker shutdown completes within its deadline, when the shutdown sequence returns, then the watchdog is
     * cancelled and never halts the process later.
     */
    @Test
    public void testCompletedShutdownCancelsWatchdog() throws Exception {
        AtomicInteger shutdownCount = new AtomicInteger();
        AtomicInteger haltCount = new AtomicInteger();
        Server server = new Server() {
            @Override
            public void startup() {
            }

            @Override
            public void shutdown() {
                shutdownCount.incrementAndGet();
            }

            @Override
            public void awaitShutdown() {
            }
        };
        Exit.setHaltProcedure((status, message) -> {
            haltCount.incrementAndGet();
            throw new IllegalStateException("unexpected halt");
        });

        Kafka$.MODULE$.shutdown(server, Duration.ofMillis(50));
        Thread.sleep(100);

        assertEquals(1, shutdownCount.get());
        assertEquals(0, haltCount.get());
    }

    /**
     * Given ElasticLogManager teardown stalls on an object commit, when the broker watchdog halts, then the accepted
     * append remains in the open WAL as recovery input.
     */
    @Test
    public void testShutdownWatchdogPreservesWalRecoveryInput() throws Exception {
        MemoryWriteAheadLog wal = spy(new MemoryWriteAheadLog());
        ObjectManager objectManager = mock(ObjectManager.class);
        CompletableFuture<CommitStreamSetObjectResponse> commitFuture = new CompletableFuture<>();
        when(objectManager.prepareObject(eq(1), anyLong())).thenReturn(CompletableFuture.completedFuture(16L));
        when(objectManager.commitStreamSetObject(any())).thenReturn(commitFuture);
        S3Storage storage = new S3Storage(new Config(), wal, mock(StreamManager.class), objectManager,
            mock(S3BlockCache.class), new MemoryObjectStorage(), mock(StorageFailureHandler.class));
        Client client = mock(Client.class);
        doAnswer(invocation -> {
            storage.shutdown();
            return null;
        }).when(client).shutdown();
        ElasticLogManager logManager = new ElasticLogManager(client, OpenStreamChecker.NOOP,
            ElasticLogManager.$lessinit$greater$default$3(), ElasticLogManager.$lessinit$greater$default$4());
        Server server = new Server() {
            @Override
            public void startup() {
            }

            @Override
            public void shutdown() {
                logManager.shutdownNow();
            }

            @Override
            public void awaitShutdown() {
            }
        };
        storage.append(StreamRecordBatch.of(233L, 0L, 10L, 1,
            Unpooled.wrappedBuffer(new byte[] {1}), DefaultByteBufSupplier.INSTANCE)).get(1, TimeUnit.SECONDS);
        CountDownLatch halted = new CountDownLatch(1);
        Exit.setHaltProcedure((status, message) -> {
            halted.countDown();
            throw new IllegalStateException("halt intercepted");
        });
        Thread shutdownThread = new Thread(
            () -> Kafka$.MODULE$.shutdown(server, Duration.ofMillis(50)), "blocked-storage-shutdown");

        try {
            shutdownThread.start();
            verify(objectManager, timeout(1000)).commitStreamSetObject(any());
            assertTrue(halted.await(5, TimeUnit.SECONDS));
            verify(wal, never()).shutdownGracefully();
            assertTrue(wal.recover().hasNext());
        } finally {
            commitFuture.complete(new CommitStreamSetObjectResponse());
            shutdownThread.join(TimeUnit.SECONDS.toMillis(5));
        }
    }
}
