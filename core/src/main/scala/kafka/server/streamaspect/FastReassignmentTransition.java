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
package kafka.server.streamaspect;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.image.TopicsDelta;
import org.apache.kafka.metadata.PartitionRegistration;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

/** Canonical source/target identity for one V6 single-replica fast reassignment metadata transition. */
final class FastReassignmentTransition {
    private final int sourceId;
    private final int targetId;

    private FastReassignmentTransition(int sourceId, int targetId) {
        this.sourceId = sourceId;
        this.targetId = targetId;
    }

    int sourceId() {
        return sourceId;
    }

    int targetId() {
        return targetId;
    }

    static Optional<FastReassignmentTransition> classify(
        TopicPartition topicPartition,
        TopicsDelta delta,
        MetadataImage newImage
    ) {
        if (!newImage.features().autoMQVersion().isFastPartitionReassignmentSupported()) {
            return Optional.empty();
        }
        TopicImage oldTopic = delta.image().getTopic(topicPartition.topic());
        TopicImage newTopic = newImage.topics().getTopic(topicPartition.topic());
        if (oldTopic == null || newTopic == null) {
            return Optional.empty();
        }
        PartitionRegistration oldPartition = oldTopic.partitions().get(topicPartition.partition());
        PartitionRegistration newPartition = newTopic.partitions().get(topicPartition.partition());
        if (oldPartition == null || newPartition == null) {
            return Optional.empty();
        }
        boolean validOwners = oldPartition.leader >= 0 && newPartition.leader >= 0
            && oldPartition.leader != newPartition.leader;
        boolean finalSingleton = newPartition.replicas.length == 1
            && newPartition.replicas[0] == newPartition.leader;
        if (!validOwners || !finalSingleton) {
            return Optional.empty();
        }
        int sourceId = oldPartition.leader;
        int targetId = newPartition.leader;
        boolean directMove = Arrays.equals(oldPartition.replicas, new int[] {sourceId});
        boolean completingMove = asSet(oldPartition.replicas).equals(Set.of(sourceId, targetId))
            && Arrays.equals(oldPartition.removingReplicas, new int[] {sourceId})
            && Arrays.equals(oldPartition.addingReplicas, new int[] {targetId});
        if (!directMove && !completingMove) {
            return Optional.empty();
        }
        return Optional.of(new FastReassignmentTransition(sourceId, targetId));
    }

    private static Set<Integer> asSet(int[] values) {
        Set<Integer> result = new HashSet<>();
        for (int value : values) {
            result.add(value);
        }
        return result;
    }
}
