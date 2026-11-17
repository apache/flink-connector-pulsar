/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.pulsar.sink.committer;

import org.apache.flink.annotation.Internal;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.IOException;
import java.nio.ByteBuffer;

/** Carries the writer's restore point across the network without changing committer state. */
@Internal
public class PulsarWriterResultSerializer implements SimpleVersionedSerializer<PulsarCommittable> {
    // Before the writer had its own serializer, this edge used committer state versions 1 and 2.
    private static final int WRITER_RESULT_VERSION = 0;
    private final PulsarCommittableSerializer committableSerializer =
            new PulsarCommittableSerializer();

    @Override
    public int getVersion() {
        return WRITER_RESULT_VERSION;
    }

    @Override
    public byte[] serialize(PulsarCommittable value) throws IOException {
        byte[] payload = committableSerializer.serialize(value);
        ByteBuffer buffer = ByteBuffer.allocate(Long.BYTES + Integer.BYTES + payload.length);
        buffer.putLong(value.getWriterRestoredCheckpointId());
        buffer.putInt(committableSerializer.getVersion());
        buffer.put(payload);
        return buffer.array();
    }

    @Override
    public PulsarCommittable deserialize(int version, byte[] bytes) throws IOException {
        if (version != WRITER_RESULT_VERSION) {
            // In-flight data restored from older jobs has no writer restore point.
            return committableSerializer.deserialize(version, bytes);
        }
        if (bytes.length < Long.BYTES + Integer.BYTES) {
            throw new IOException("Truncated Pulsar writer result");
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        long restorePoint = buffer.getLong();
        int stateVersion = buffer.getInt();
        byte[] payload = new byte[buffer.remaining()];
        buffer.get(payload);
        PulsarCommittable value = committableSerializer.deserialize(stateVersion, payload);
        return new PulsarCommittable(
                value.getTxnID(),
                value.getLatestPublishedMessages(),
                value.getVersion(),
                restorePoint);
    }
}
