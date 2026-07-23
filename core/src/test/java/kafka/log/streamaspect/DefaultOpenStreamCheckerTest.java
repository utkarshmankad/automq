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

import org.apache.kafka.common.metadata.S3StreamRecord;
import org.apache.kafka.image.DeltaList;
import org.apache.kafka.image.FeaturesImage;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.S3StreamMetadataImage;
import org.apache.kafka.image.S3StreamsMetadataImage;
import org.apache.kafka.metadata.migration.ZkMigrationState;
import org.apache.kafka.metadata.stream.RangeMetadata;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.common.automq.AutoMQVersion;

import com.automq.stream.s3.metadata.StreamState;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Verifies durable stream ownership classification at the broker open-check boundary. */
@Tag("S3Unit")
public class DefaultOpenStreamCheckerTest {
    private static final long STREAM_ID = 7L;
    private static final int SOURCE_ID = 1;
    private static final int TARGET_ID = 2;

    /** A V6 closed stream owned by another node remains identifiable after the target broker restarts. */
    @Test
    public void testClosedStreamPreviousOwnerClassifiesFastTargetAcrossRestart() {
        MetadataImage sourceOwned = image(AutoMQVersion.V6, StreamState.CLOSED, SOURCE_ID);
        MetadataImage targetOwned = image(AutoMQVersion.V6, StreamState.CLOSED, TARGET_ID);
        MetadataImage legacy = image(AutoMQVersion.V5, StreamState.CLOSED, SOURCE_ID);

        assertTrue(DefaultOpenStreamChecker.isFastReassignmentTarget(sourceOwned, STREAM_ID, TARGET_ID));
        assertFalse(DefaultOpenStreamChecker.isFastReassignmentTarget(targetOwned, STREAM_ID, TARGET_ID));
        assertFalse(DefaultOpenStreamChecker.isFastReassignmentTarget(legacy, STREAM_ID, TARGET_ID));
    }

    private static MetadataImage image(AutoMQVersion version, StreamState state, int ownerId) {
        FeaturesImage features = new FeaturesImage(
            Map.of(AutoMQVersion.FEATURE_NAME, version.featureLevel()),
            MetadataVersion.latestProduction(), ZkMigrationState.NONE);
        RangeMetadata range = new RangeMetadata(STREAM_ID, 3L, 0, 0L, 12L, ownerId);
        S3StreamMetadataImage stream = new S3StreamMetadataImage(STREAM_ID, 3L, state,
            new S3StreamRecord.TagCollection(), 0L, List.of(range), DeltaList.empty());
        S3StreamsMetadataImage streams = mock(S3StreamsMetadataImage.class);
        when(streams.getStreamMetadata(STREAM_ID)).thenReturn(stream);
        MetadataImage image = mock(MetadataImage.class);
        when(image.features()).thenReturn(features);
        when(image.streamsMetadata()).thenReturn(streams);
        return image;
    }
}
