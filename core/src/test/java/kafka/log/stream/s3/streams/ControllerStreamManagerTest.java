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

package kafka.log.stream.s3.streams;

import kafka.log.stream.s3.network.ControllerRequestSender;
import kafka.log.stream.s3.network.ControllerRequestSender.RequestTask;
import kafka.log.stream.s3.network.ControllerRequestSender.ResponseHandleResult;

import org.apache.kafka.common.message.CloseStreamsRequestData.CloseStreamRequest;
import org.apache.kafka.common.message.CloseStreamsResponseData.CloseStreamResponse;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.s3.CloseStreamsRequest;
import org.apache.kafka.server.common.automq.AutoMQVersion;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Field;
import java.util.concurrent.CompletionException;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Verifies that broker close requests expose only fields supported by the finalized AutoMQ version.
 */
@Tag("S3Unit")
public class ControllerStreamManagerTest {

    /**
     * Given the same fast-close boundary, V5 emits legacy metadata while V6 emits the tagged end offset.
     */
    @Test
    public void testEndOffsetEmissionIsGatedByFinalizedVersion() {
        assertEquals(-1L, captureCloseRequest(AutoMQVersion.V5, 10L).endOffset());
        assertEquals(10L, captureCloseRequest(AutoMQVersion.V6, 10L).endOffset());
    }

    /**
     * Given finalized V5 and V6 cluster versions, fast close capability follows the finalized version gate.
     */
    @Test
    public void testFastCloseCapabilityIsGatedByFinalizedVersion() {
        assertFalse(new ControllerStreamManager(null, null, 1, 2L,
            () -> AutoMQVersion.V5, false).isFastCloseSupported());
        assertTrue(new ControllerStreamManager(null, null, 1, 2L,
            () -> AutoMQVersion.V6, false).isFastCloseSupported());
    }

    /**
     * Given a recovery close is fenced by a newer owner, failover treats it as terminal success
     * while a normal manager retains the existing exceptional result.
     */
    @Test
    public void testOnlyFailoverAcceptsFencedCloseAsTerminal() {
        ControllerRequestSender failoverSender = fencedCloseSender();
        ControllerStreamManager failoverManager = new ControllerStreamManager(
            null, failoverSender, 1, 2L, () -> AutoMQVersion.V6, true);
        assertDoesNotThrow(() -> failoverManager.closeStream0(3L, 4L, 1, 2L).join());

        ControllerRequestSender normalSender = fencedCloseSender();
        ControllerStreamManager normalManager = new ControllerStreamManager(
            null, normalSender, 1, 2L, () -> AutoMQVersion.V6, false);
        assertThrows(CompletionException.class,
            () -> normalManager.closeStream0(3L, 4L, 1, 2L).join());
    }

    private CloseStreamRequest captureCloseRequest(AutoMQVersion version, long endOffset) {
        ControllerRequestSender sender = mock(ControllerRequestSender.class);
        ControllerStreamManager manager = new ControllerStreamManager(null, sender, 1, 2L,
            () -> version, false);

        manager.closeStream0(3L, 4L, 1, 2L, endOffset);

        ArgumentCaptor<ControllerRequestSender.RequestTask> captor =
            ArgumentCaptor.forClass(ControllerRequestSender.RequestTask.class);
        verify(sender).send(captor.capture());
        CloseStreamsRequest request = (CloseStreamsRequest) captor.getValue().request()
            .toRequestBuilder().build((short) 0);
        return request.data().closeStreamRequests().get(0);
    }

    @SuppressWarnings("unchecked")
    private ControllerRequestSender fencedCloseSender() {
        ControllerRequestSender sender = mock(ControllerRequestSender.class);
        doAnswer(invocation -> {
            RequestTask<CloseStreamResponse, Void> task = invocation.getArgument(0);
            Field handlerField = RequestTask.class.getDeclaredField("responseHandler");
            handlerField.setAccessible(true);
            Function<CloseStreamResponse, ResponseHandleResult<Void>> handler =
                (Function<CloseStreamResponse, ResponseHandleResult<Void>>) handlerField.get(task);
            try {
                ResponseHandleResult<Void> result = handler.apply(
                    new CloseStreamResponse().setErrorCode(Errors.STREAM_FENCED.code()));
                task.complete(result.getResponse());
            } catch (Throwable exception) {
                task.completeExceptionally(exception);
            }
            return null;
        }).when(sender).send(any());
        return sender;
    }
}
