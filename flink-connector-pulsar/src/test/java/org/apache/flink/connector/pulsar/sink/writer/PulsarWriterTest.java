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

package org.apache.flink.connector.pulsar.sink.writer;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobInfo;
import org.apache.flink.api.common.JobInfoImpl;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.common.TaskInfoImpl;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.operators.ProcessingTimeService;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.pulsar.common.crypto.PulsarCrypto;
import org.apache.flink.connector.pulsar.sink.committer.MessageIdPojo;
import org.apache.flink.connector.pulsar.sink.committer.PulsarCommittable;
import org.apache.flink.connector.pulsar.sink.config.SinkConfiguration;
import org.apache.flink.connector.pulsar.sink.writer.context.PulsarSinkContext;
import org.apache.flink.connector.pulsar.sink.writer.delayer.FixedMessageDelayer;
import org.apache.flink.connector.pulsar.sink.writer.delayer.MessageDelayer;
import org.apache.flink.connector.pulsar.sink.writer.message.PulsarMessage;
import org.apache.flink.connector.pulsar.sink.writer.router.RoundRobinTopicRouter;
import org.apache.flink.connector.pulsar.sink.writer.router.TopicRouter;
import org.apache.flink.connector.pulsar.sink.writer.serializer.PulsarSchemaWrapper;
import org.apache.flink.connector.pulsar.sink.writer.serializer.PulsarSerializationSchema;
import org.apache.flink.connector.pulsar.sink.writer.topic.MetadataListener;
import org.apache.flink.connector.pulsar.source.enumerator.topic.TopicPartition;
import org.apache.flink.connector.pulsar.testutils.PulsarTestSuiteBase;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.groups.OperatorIOMetricGroup;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.metrics.testutils.MetricListener;
import org.apache.flink.runtime.mailbox.SyncMailboxExecutor;
import org.apache.flink.runtime.metrics.groups.MetricsGroupTestUtils;
import org.apache.flink.runtime.metrics.groups.UnregisteredMetricGroups;
import org.apache.flink.streaming.runtime.tasks.TestProcessingTimeService;
import org.apache.flink.util.UserCodeClassLoader;

import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collection;
import java.util.List;
import java.util.OptionalLong;

import static java.util.Collections.singletonList;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.commons.lang3.RandomStringUtils.randomAlphabetic;
import static org.apache.flink.connector.base.DeliveryGuarantee.EXACTLY_ONCE;
import static org.apache.flink.connector.pulsar.sink.PulsarSinkOptions.PULSAR_BATCHING_ENABLED;
import static org.apache.flink.connector.pulsar.sink.PulsarSinkOptions.PULSAR_PRODUCER_NAME;
import static org.apache.flink.connector.pulsar.sink.PulsarSinkOptions.PULSAR_WRITE_SCHEMA_EVOLUTION;
import static org.apache.flink.runtime.testutils.CommonTestUtils.waitUntilCondition;
import static org.apache.pulsar.client.api.Schema.STRING;
import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link PulsarWriter}. */
class PulsarWriterTest extends PulsarTestSuiteBase {

    private static final SinkWriter.Context CONTEXT = new MockSinkWriterContext();

    @ParameterizedTest
    @EnumSource(DeliveryGuarantee.class)
    void writeMessagesToPulsar(DeliveryGuarantee guarantee) throws Exception {
        String topic = "writer-" + randomAlphabetic(10);
        operator().createTopic(topic, 8);
        MetadataListener listener = new MetadataListener(singletonList(topic));

        writeMessageAndVerify(guarantee, listener, topic);
    }

    @Test
    void writeMessagesToPulsarWithTopicAutoCreation() throws Exception {
        String topic = "non-existed-topic-" + randomAlphabetic(10);
        MetadataListener listener = new MetadataListener();

        writeMessageAndVerify(DeliveryGuarantee.AT_LEAST_ONCE, listener, topic);
    }

    @ParameterizedTest(name = "batchingEnabled={0}")
    @ValueSource(booleans = {false, true})
    void duplicateOnlyCheckpointHasNoPublishedMessageIds(boolean batchingEnabled) throws Exception {
        String topic = "persistent://public/default/writer-dedup-" + randomAlphabetic(10);
        operator().createTopic(topic, 0);
        operator().admin().topicPolicies().setDeduplicationStatus(topic, true);
        waitUntilCondition(
                () ->
                        "Enabled"
                                .equals(
                                        operator()
                                                .admin()
                                                .topics()
                                                .getStats(topic)
                                                .getDeduplicationStatus()),
                100L,
                300);

        Configuration config = operator().sinkConfig(EXACTLY_ONCE);
        config.set(PULSAR_BATCHING_ENABLED, batchingEnabled);
        // Keep one producer identity across checkpoints for sequence-ID deduplication.
        config.set(PULSAR_PRODUCER_NAME, "writer-dedup-" + randomAlphabetic(10));
        SinkConfiguration configuration = new SinkConfiguration(config);
        PulsarSerializationSchema<Long> schema =
                (sequenceId, context) ->
                        PulsarMessage.builder(STRING, sequenceId.toString())
                                .sequenceId(sequenceId)
                                .build();

        try (PulsarWriter<Long> writer =
                        new PulsarWriter<>(
                                configuration,
                                schema,
                                new MetadataListener(singletonList(topic)),
                                new DynamicTopicRouter<>(configuration, topic),
                                MessageDelayer.never(),
                                PulsarCrypto.disabled(),
                                new MockInitContext());
                Consumer<String> consumer = operator().createConsumer(topic, STRING)) {
            writer.write(0L, CONTEXT);
            PulsarCommittable original = flushAndCommit(writer);
            Message<String> firstMessage = consumer.receive(10, SECONDS);
            assertThat(firstMessage).isNotNull();
            assertThat(firstMessage.getValue()).isEqualTo("0");
            assertLatestMessage(original, topic, firstMessage);

            // A duplicate-only checkpoint must still commit its transaction, but has no new
            // persisted position to include in the committable.
            writeDuplicateAndVerifyNoAppend(writer, topic, 0L);
            PulsarCommittable duplicate = flushAndCommit(writer);
            assertThat(duplicate.getTxnID()).isNotEqualTo(original.getTxnID());
            assertThat(duplicate.getLatestPublishedMessages())
                    .as(
                            "A checkpoint that published no messages must not record a persisted position")
                    .isEmpty();

            // Flush separately so batching cannot combine duplicates with the new message.
            writeDuplicateAndVerifyNoAppend(writer, topic, 0L);
            writer.write(1L, CONTEXT);
            writer.flush(false);
            writeDuplicateAndVerifyNoAppend(writer, topic, 0L);
            PulsarCommittable mixed = flushAndCommit(writer);
            Message<String> nextMessage = consumer.receive(10, SECONDS);
            assertThat(nextMessage).isNotNull();
            assertThat(nextMessage.getValue()).isEqualTo("1");
            assertLatestMessage(mixed, topic, nextMessage);
            assertThat(writer.prepareCommit()).isEmpty();
        }
    }

    private void writeDuplicateAndVerifyNoAppend(
            PulsarWriter<Long> writer, String topic, long sequenceId) throws Exception {
        MessageId lastMessageId = operator().admin().topics().getLastMessageId(topic);
        writer.write(sequenceId, CONTEXT);
        writer.flush(false);
        // Compare before committing, since a transaction commit appends its own marker.
        assertThat(operator().admin().topics().getLastMessageId(topic))
                .as("A deduplicated send must not append a ledger entry")
                .isEqualTo(lastMessageId);
    }

    private PulsarCommittable flushAndCommit(PulsarWriter<?> writer) throws Exception {
        writer.flush(false);
        Collection<PulsarCommittable> committables = writer.prepareCommit();
        assertThat(committables).hasSize(1);
        PulsarCommittable committable = committables.iterator().next();
        operator().coordinatorClient().commit(committable.getTxnID());
        return committable;
    }

    private static void assertLatestMessage(
            PulsarCommittable committable, String topic, Message<?> message) {
        MessageIdAdv messageId = (MessageIdAdv) message.getMessageId();
        assertThat(committable.getLatestPublishedMessages())
                .containsOnlyKeys(topic)
                .containsEntry(
                        topic,
                        new MessageIdPojo(
                                messageId.getLedgerId(),
                                messageId.getEntryId(),
                                messageId.getBatchSize(),
                                messageId.getBatchIndex(),
                                messageId.getPartitionIndex()));
    }

    private void writeMessageAndVerify(
            DeliveryGuarantee guarantee, MetadataListener listener, String topic) throws Exception {
        SinkConfiguration configuration = sinkConfiguration(guarantee);
        TopicRouter<String> router = new DynamicTopicRouter<>(configuration, topic);
        PulsarSerializationSchema<String> schema = new PulsarSchemaWrapper<>(STRING);
        FixedMessageDelayer<String> delayer = MessageDelayer.never();
        MockInitContext initContext = new MockInitContext();

        try (MetadataListener metadataListener = listener;
                PulsarWriter<String> writer =
                        new PulsarWriter<>(
                                configuration,
                                schema,
                                metadataListener,
                                router,
                                delayer,
                                PulsarCrypto.disabled(),
                                initContext)) {

            writer.flush(false);
            writer.prepareCommit();
            writer.flush(false);
            writer.prepareCommit();

            String message = randomAlphabetic(10);
            writer.write(message, CONTEXT);
            writer.flush(false);

            Collection<PulsarCommittable> committables = writer.prepareCommit();
            if (guarantee != EXACTLY_ONCE) {
                assertThat(committables).isEmpty();
            } else {
                assertThat(committables).hasSize(1);
                PulsarCommittable committable =
                        committables.stream()
                                .findFirst()
                                .orElseThrow(IllegalArgumentException::new);
                assertThat(committable.getLatestPublishedMessages()).hasSize(1);
                TransactionCoordinatorClient coordinatorClient = operator().coordinatorClient();
                coordinatorClient.commit(committable.getTxnID());
            }

            String consumedMessage = operator().receiveMessage(topic, STRING).getValue();
            assertThat(consumedMessage).isEqualTo(message);
        }
    }

    private SinkConfiguration sinkConfiguration(DeliveryGuarantee deliveryGuarantee) {
        Configuration configuration = operator().sinkConfig(deliveryGuarantee);
        configuration.set(PULSAR_WRITE_SCHEMA_EVOLUTION, true);

        return new SinkConfiguration(configuration);
    }

    private static class DynamicTopicRouter<IN> implements TopicRouter<IN> {
        private static final long serialVersionUID = -2855742316603280628L;

        private final RoundRobinTopicRouter<IN> robinTopicRouter;
        private final String topic;

        public DynamicTopicRouter(SinkConfiguration configuration, String topic) {
            this.robinTopicRouter = new RoundRobinTopicRouter<>(configuration);
            this.topic = topic;
        }

        @Override
        public TopicPartition route(
                IN in, String key, List<TopicPartition> partitions, PulsarSinkContext context) {
            if (partitions.isEmpty()) {
                return new TopicPartition(topic);
            } else {
                return robinTopicRouter.route(in, key, partitions, context);
            }
        }
    }

    private static class MockInitContext implements WriterInitContext {

        private final MetricListener metricListener;
        private final OperatorIOMetricGroup ioMetricGroup;
        private final SinkWriterMetricGroup metricGroup;
        private final ProcessingTimeService timeService;
        private final JobInfo jobInfo;
        private final TaskInfo taskInfo;

        private MockInitContext() {
            this.metricListener = new MetricListener();
            this.ioMetricGroup =
                    UnregisteredMetricGroups.createUnregisteredOperatorMetricGroup()
                            .getIOMetricGroup();
            MetricGroup metricGroup = metricListener.getMetricGroup();
            this.metricGroup =
                    MetricsGroupTestUtils.mockWriterMetricGroup(metricGroup, ioMetricGroup);
            this.timeService = new TestProcessingTimeService();
            this.jobInfo = new JobInfoImpl(new JobID(), "pulsar-writer-test");
            this.taskInfo = new TaskInfoImpl("pulsar-writer-test-task", 1, 0, 1, 0);
        }

        @Override
        public UserCodeClassLoader getUserCodeClassLoader() {
            throw new UnsupportedOperationException("Not implemented.");
        }

        @Override
        public MailboxExecutor getMailboxExecutor() {
            return new SyncMailboxExecutor();
        }

        @Override
        public ProcessingTimeService getProcessingTimeService() {
            return timeService;
        }

        @Override
        public boolean isObjectReuseEnabled() {
            return false;
        }

        @Override
        public <IN> TypeSerializer<IN> createInputSerializer() {
            return null;
        }

        @Override
        public SinkWriterMetricGroup metricGroup() {
            return metricGroup;
        }

        @Override
        public OptionalLong getRestoredCheckpointId() {
            return OptionalLong.empty();
        }

        @Override
        public SerializationSchema.InitializationContext
                asSerializationSchemaInitializationContext() {
            return new SerializationSchema.InitializationContext() {
                @Override
                public MetricGroup getMetricGroup() {
                    return metricGroup;
                }

                @Override
                public UserCodeClassLoader getUserCodeClassLoader() {
                    return null;
                }
            };
        }

        @Override
        public JobInfo getJobInfo() {
            return jobInfo;
        }

        @Override
        public TaskInfo getTaskInfo() {
            return taskInfo;
        }
    }

    private static class MockSinkWriterContext implements SinkWriter.Context {
        @Override
        public long currentWatermark() {
            return 0;
        }

        @Override
        public Long timestamp() {
            return null;
        }
    }
}
