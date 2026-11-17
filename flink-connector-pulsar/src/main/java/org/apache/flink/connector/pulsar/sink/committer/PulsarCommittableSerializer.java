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

import org.apache.flink.core.io.SimpleVersionedSerializer;

import org.apache.pulsar.client.api.transaction.TxnID;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * A serializer used to serialize {@link PulsarCommittable}.
 *
 * <p>Version 2 preserves the Version 1 field prefix, allowing the current connector to restore
 * Version 1 state while adding the per-topic message IDs needed for recovery checks. The former
 * topic field holds a placeholder that distinguishes Version 1 origins from Version 2 origins,
 * including across repeated snapshots. Readers that only accept the original Version 2 placeholder
 * cannot read the restored-Version-1 placeholder.
 */
public class PulsarCommittableSerializer implements SimpleVersionedSerializer<PulsarCommittable> {

    /** The version used for newly created committables. */
    public static final int CURRENT_VERSION = 2;

    static final String V2_LEGACY_TOPIC = "unknown_due_to_v2_serialization";

    static final String V1_RESTORED_TOPIC = "restored_from_v1";

    @Override
    public int getVersion() {
        return CURRENT_VERSION;
    }

    @Override
    public byte[] serialize(PulsarCommittable obj) throws IOException {
        int version = obj.getVersion();
        validateVersion(version);
        Map<String, MessageIdPojo> messages = obj.getLatestPublishedMessages();
        if (version == 1 && !messages.isEmpty()) {
            throw new IOException("V1 committable must not contain published message IDs.");
        }
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream output = new DataOutputStream(bytes)) {
            TxnID txnID = obj.getTxnID();
            output.writeLong(txnID.getMostSigBits());
            output.writeLong(txnID.getLeastSigBits());
            // Keep the V2 field layout while preserving the committable's original version.
            output.writeUTF(version == 1 ? V1_RESTORED_TOPIC : V2_LEGACY_TOPIC);

            output.writeInt(messages.size());
            for (Map.Entry<String, MessageIdPojo> entry : messages.entrySet()) {
                MessageIdPojo messageId = entry.getValue();
                output.writeUTF(entry.getKey());
                output.writeLong(messageId.getLedgerId());
                output.writeLong(messageId.getEntryId());
                output.writeInt(messageId.getBatchSize());
                output.writeInt(messageId.getBatchIndex());
                output.writeInt(messageId.getPartitionIndex());
            }
            output.flush();
            return bytes.toByteArray();
        }
    }

    @Override
    public PulsarCommittable deserialize(int version, byte[] serialized) throws IOException {
        validateVersion(version);
        try (final ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
                final DataInputStream in = new DataInputStream(bais)) {
            long mostSigBits = in.readLong();
            long leastSigBits = in.readLong();
            TxnID txnID = new TxnID(mostSigBits, leastSigBits);
            // The V1 topic slot stores the originating version's placeholder in V2 state.
            String topic = in.readUTF();
            if (version == 1 && topic.isEmpty()) {
                throw new IOException("Corrupt V1 committable: topic must not be empty.");
            }
            int committableVersion = version;
            if (version == CURRENT_VERSION) {
                if (V1_RESTORED_TOPIC.equals(topic)) {
                    committableVersion = 1;
                } else if (!V2_LEGACY_TOPIC.equals(topic)) {
                    throw new IOException(
                            "Corrupt V2 committable: expected placeholder topic '"
                                    + V2_LEGACY_TOPIC
                                    + "' or '"
                                    + V1_RESTORED_TOPIC
                                    + "' but found '"
                                    + topic
                                    + "'.");
                }
            }

            Map<String, MessageIdPojo> messages = Collections.emptyMap();
            if (version == CURRENT_VERSION) {
                int messageCount = in.readInt();
                if (messageCount < 0) {
                    throw new IOException("Negative number of published messages: " + messageCount);
                }
                if (committableVersion == 1 && messageCount != 0) {
                    throw new IOException(
                            "Corrupt V2 committable: placeholder '"
                                    + V1_RESTORED_TOPIC
                                    + "' requires zero published messages, but found "
                                    + messageCount
                                    + ".");
                }

                messages = new HashMap<>();
                for (int i = 0; i < messageCount; i++) {
                    String messageTopic = in.readUTF();
                    MessageIdPojo messageId =
                            new MessageIdPojo(
                                    in.readLong(),
                                    in.readLong(),
                                    in.readInt(),
                                    in.readInt(),
                                    in.readInt());
                    messages.put(messageTopic, messageId);
                }
            }
            if (in.available() != 0) {
                throw new IOException("Trailing bytes in Pulsar committable state");
            }
            return new PulsarCommittable(
                    txnID, messages, committableVersion, PulsarCommittable.FROM_CHECKPOINT);
        }
    }

    private static void validateVersion(int version) throws IOException {
        if (version < 1 || version > CURRENT_VERSION) {
            throw new IOException("Unsupported Pulsar committable version: " + version);
        }
    }
}
