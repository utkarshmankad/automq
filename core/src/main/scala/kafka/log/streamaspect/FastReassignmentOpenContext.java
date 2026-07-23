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

import java.util.concurrent.atomic.AtomicBoolean;

/** Defers the successful target-open marker until the broker partition reaches write readiness. */
public final class FastReassignmentOpenContext {
    private final Uuid topicId;
    private final int partitionId;
    private final long handoffEndOffset;
    private final FastReassignmentObservability.OpenResult result;
    private final FastReassignmentMetrics.FallbackReason reason;
    private final long metaStreamOpenNanos;
    private final long replayNanos;
    private final long remainingStreamOpenNanos;
    private final long readinessStartNanos;
    private final AtomicBoolean completed = new AtomicBoolean();

    FastReassignmentOpenContext(
        Uuid topicId,
        int partitionId,
        long handoffEndOffset,
        FastReassignmentObservability.OpenResult result,
        FastReassignmentMetrics.FallbackReason reason,
        long metaStreamOpenNanos,
        long replayNanos,
        long remainingStreamOpenNanos,
        long readinessStartNanos
    ) {
        this.topicId = topicId;
        this.partitionId = partitionId;
        this.handoffEndOffset = handoffEndOffset;
        this.result = result;
        this.reason = reason;
        this.metaStreamOpenNanos = metaStreamOpenNanos;
        this.replayNanos = replayNanos;
        this.remainingStreamOpenNanos = remainingStreamOpenNanos;
        this.readinessStartNanos = readinessStartNanos;
    }

    /** Records and logs successful readiness once, at the broker partition boundary. */
    public void complete() {
        if (!completed.compareAndSet(false, true)) {
            return;
        }
        long totalReadinessNanos = System.nanoTime() - readinessStartNanos;
        FastReassignmentMetrics.recordPhase(FastReassignmentMetrics.Phase.TOTAL_READINESS, totalReadinessNanos);
        FastReassignmentObservability.logOpen(topicId, partitionId, handoffEndOffset, result, reason,
            metaStreamOpenNanos, replayNanos, remainingStreamOpenNanos, totalReadinessNanos);
    }
}
