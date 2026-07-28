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

import java.util.Locale;

/** Stable result of sending one optional partition handoff to its target broker. */
public final class PartitionHandoffSendResult {
    private static final PartitionHandoffSendResult SUCCESS =
        new PartitionHandoffSendResult(true, Reason.NONE);
    private static final PartitionHandoffSendResult FAILURE =
        new PartitionHandoffSendResult(false, Reason.SEND_FAILURE);
    private static final PartitionHandoffSendResult TIMEOUT =
        new PartitionHandoffSendResult(false, Reason.SEND_TIMEOUT);
    private static final PartitionHandoffSendResult TOO_LARGE =
        new PartitionHandoffSendResult(false, Reason.HANDOFF_TOO_LARGE);

    private final boolean succeeded;
    private final Reason reason;

    private PartitionHandoffSendResult(boolean succeeded, Reason reason) {
        this.succeeded = succeeded;
        this.reason = reason;
    }

    /** Returns the successful send outcome. */
    public static PartitionHandoffSendResult success() {
        return SUCCESS;
    }

    /** Returns the generic failed send outcome. */
    public static PartitionHandoffSendResult failure() {
        return FAILURE;
    }

    /** Returns the send-timeout outcome. */
    public static PartitionHandoffSendResult timeout() {
        return TIMEOUT;
    }

    /** Returns the request-size fallback outcome. */
    public static PartitionHandoffSendResult tooLarge() {
        return TOO_LARGE;
    }

    /** Returns true only when the target acknowledged staging. */
    public boolean succeeded() {
        return succeeded;
    }

    /** Returns the stable fallback reason, or {@code NONE} on success. */
    public Reason reason() {
        return reason;
    }

    /** Finite reason values in the stable source lifecycle marker contract. */
    public enum Reason {
        NONE,
        SEND_FAILURE,
        SEND_TIMEOUT,
        HANDOFF_TOO_LARGE;

        /** Returns the lower-snake-case log value. */
        public String logValue() {
            return name().toLowerCase(Locale.ROOT);
        }
    }
}
