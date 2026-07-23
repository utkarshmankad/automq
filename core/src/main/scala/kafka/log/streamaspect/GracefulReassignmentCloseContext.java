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

import java.util.Objects;

/**
 * The complete capability required to fast-close a graceful reassignment source.
 *
 * <p>Presence of this context enables the V6 freeze-and-handoff close path. Keeping the target, topic identity,
 * and preparer together prevents callers from accidentally requesting fast close without a usable handoff attempt.
 */
public final class GracefulReassignmentCloseContext {
    private final Node target;
    private final Uuid topicId;
    private final PartitionHandoffPreparer preparer;

    /**
     * Creates a fast-close capability. All arguments are required.
     */
    public GracefulReassignmentCloseContext(Node target, Uuid topicId, PartitionHandoffPreparer preparer) {
        this.target = Objects.requireNonNull(target, "target");
        this.topicId = Objects.requireNonNull(topicId, "topicId");
        this.preparer = Objects.requireNonNull(preparer, "preparer");
    }

    /**
     * Returns the healthy reassignment target that can receive the optional handoff.
     */
    public Node target() {
        return target;
    }

    /**
     * Returns the stable topic identity included in the handoff cache key.
     */
    public Uuid topicId() {
        return topicId;
    }

    /**
     * Returns the single-attempt handoff transport.
     */
    public PartitionHandoffPreparer preparer() {
        return preparer;
    }
}
