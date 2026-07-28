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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Locale;

/** Emits the stable operator-facing markers for fast reassignment lifecycle transitions. */
public final class FastReassignmentObservability {
    private static final Logger LOGGER = LoggerFactory.getLogger(FastReassignmentObservability.class);

    private FastReassignmentObservability() {
    }

    static void logPrepare(
        PartitionHandoff.Key correlation,
        PartitionHandoffPreparer.PrepareResult result
    ) {
        LOGGER.info("FAST_REASSIGNMENT_PREPARE topicId={} partitionId={} handoffEndOffset={} result={} reason={}",
            correlation.topicId(), correlation.partitionId(), correlation.metaStreamHandoffEndOffset(),
            result.prepared() ? "success" : "fallback",
            result.fallbackReason().logValue());
    }

    static void logClose(
        PartitionHandoff.Key correlation,
        PartitionHandoffPreparer.PrepareResult prepareResult
    ) {
        LOGGER.info("FAST_REASSIGNMENT_CLOSE topicId={} partitionId={} handoffEndOffset={} result={} reason={}",
            correlation.topicId(), correlation.partitionId(), correlation.metaStreamHandoffEndOffset(), "success",
            prepareResult.fallbackReason().logValue());
    }

    static void logOpen(PartitionHandoff.Key correlation) {
        LOGGER.info("FAST_REASSIGNMENT_OPEN topicId={} partitionId={} handoffEndOffset={} result=handoff",
            correlation.topicId(), correlation.partitionId(), correlation.metaStreamHandoffEndOffset());
    }

    /** Finite reason values in the stable lifecycle marker contract. */
    public enum FallbackReason {
        NONE,
        PREPARE_FAILURE,
        PREPARE_TIMEOUT,
        HANDOFF_TOO_LARGE,
        CACHE_MISS,
        CACHE_EXPIRED,
        CACHE_SIZE_EVICTED;

        /** Returns the lower-snake-case log value. */
        public String logValue() {
            return name().toLowerCase(Locale.ROOT);
        }
    }
}
