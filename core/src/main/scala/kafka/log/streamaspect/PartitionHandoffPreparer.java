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

import java.util.Locale;
import java.util.concurrent.CompletableFuture;

/**
 * One-attempt boundary for staging an optional frozen partition metadata handoff on a target broker.
 */
@FunctionalInterface
public interface PartitionHandoffPreparer {
    /**
     * Attempts to stage one handoff. Any false or exceptional result requires ObjectStorage fallback.
     *
     * @param target healthy target broker
     * @param handoff frozen source partition metadata
     * @return true only when the target acknowledged staging
     */
    CompletableFuture<Boolean> prepare(Node target, PartitionHandoff handoff);

    /** Stable source-side outcome of the optional prepare attempt. */
    final class PrepareResult {
        private static final PrepareResult SUCCESS =
            new PrepareResult(true, Reason.NONE);
        private static final PrepareResult FAILURE =
            new PrepareResult(false, Reason.PREPARE_FAILURE);
        private static final PrepareResult TIMEOUT =
            new PrepareResult(false, Reason.PREPARE_TIMEOUT);
        private static final PrepareResult TOO_LARGE =
            new PrepareResult(false, Reason.HANDOFF_TOO_LARGE);

        private final boolean prepared;
        private final Reason reason;

        private PrepareResult(boolean prepared, Reason reason) {
            this.prepared = prepared;
            this.reason = reason;
        }

        /** Returns the successful prepare outcome. */
        public static PrepareResult success() {
            return SUCCESS;
        }

        /** Returns the generic failed prepare outcome. */
        public static PrepareResult failure() {
            return FAILURE;
        }

        /** Returns the prepare-timeout outcome. */
        public static PrepareResult timeout() {
            return TIMEOUT;
        }

        /** Returns the request-size fallback outcome. */
        public static PrepareResult tooLarge() {
            return TOO_LARGE;
        }

        /** Returns true only when the target acknowledged staging. */
        public boolean prepared() {
            return prepared;
        }

        /** Returns the stable fallback reason, or {@code NONE} on success. */
        public Reason reason() {
            return reason;
        }

        /** Finite reason values in the stable source lifecycle marker contract. */
        public enum Reason {
            NONE,
            PREPARE_FAILURE,
            PREPARE_TIMEOUT,
            HANDOFF_TOO_LARGE;

            /** Returns the lower-snake-case log value. */
            public String logValue() {
                return name().toLowerCase(Locale.ROOT);
            }
        }
    }
}
