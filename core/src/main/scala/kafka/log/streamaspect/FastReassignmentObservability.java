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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Locale;
import java.util.concurrent.TimeUnit;

/** Emits the stable operator-facing markers for fast reassignment lifecycle transitions. */
public final class FastReassignmentObservability {
    private static final Logger LOGGER = LoggerFactory.getLogger(FastReassignmentObservability.class);

    private FastReassignmentObservability() {
    }

    static void logPrepare(
        Uuid topicId,
        int partitionId,
        long handoffEndOffset,
        PartitionHandoffPreparer.PrepareResult result,
        long freezeNanos,
        long prepareNanos
    ) {
        LOGGER.info("FAST_REASSIGNMENT_PREPARE topicId={} partitionId={} handoffEndOffset={} result={} reason={} "
                + "freezeMs={} lingerPrepareMs={}",
            topicId, partitionId, handoffEndOffset, result.prepared() ? "success" : "fallback",
            result.fallbackReason().logValue(), millis(freezeNanos), millis(prepareNanos));
    }

    static void logClose(
        Uuid topicId,
        int partitionId,
        long handoffEndOffset,
        PartitionHandoffPreparer.PrepareResult prepareResult,
        long inflightDrainNanos,
        long freezeNanos,
        long prepareNanos,
        long controllerCloseNanos
    ) {
        LOGGER.info("FAST_REASSIGNMENT_CLOSE topicId={} partitionId={} handoffEndOffset={} result={} reason={} "
                + "inflightDrainMs={} freezeMs={} lingerPrepareMs={} controllerCloseMs={}",
            topicId, partitionId, handoffEndOffset, "success", prepareResult.fallbackReason().logValue(),
            millis(inflightDrainNanos), millis(freezeNanos), millis(prepareNanos), millis(controllerCloseNanos));
    }

    static void logOpen(
        Uuid topicId,
        int partitionId,
        long handoffEndOffset,
        OpenResult result,
        FallbackReason reason,
        long metaStreamOpenNanos,
        long replayNanos,
        long remainingStreamOpenNanos,
        long totalReadinessNanos
    ) {
        LOGGER.info("FAST_REASSIGNMENT_OPEN topicId={} partitionId={} handoffEndOffset={} result={} reason={} "
                + "metaStreamOpenMs={} replayMs={} remainingStreamOpenMs={} totalReadinessMs={}",
            topicId, partitionId, handoffEndOffset, result.logValue(), reason.logValue(), millis(metaStreamOpenNanos),
            millis(replayNanos), millis(remainingStreamOpenNanos), millis(totalReadinessNanos));
    }

    private static long millis(long durationNanos) {
        return Math.max(0L, TimeUnit.NANOSECONDS.toMillis(durationNanos));
    }

    /** Finite result values in the stable target-open marker contract. */
    public enum OpenResult {
        HANDOFF,
        FALLBACK,
        FAILURE;

        /** Returns the lower-case log value. */
        public String logValue() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /** Finite reason values in the stable lifecycle marker contract. */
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

        /** Returns the lower-snake-case log value. */
        public String logValue() {
            return name().toLowerCase(Locale.ROOT);
        }
    }
}
