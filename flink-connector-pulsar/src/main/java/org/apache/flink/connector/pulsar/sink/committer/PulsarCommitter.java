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
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.pulsar.sink.PulsarSink;
import org.apache.flink.connector.pulsar.sink.committer.PulsarTransactionAdmin.TransactionState;
import org.apache.flink.connector.pulsar.sink.config.SinkConfiguration;
import org.apache.flink.util.FlinkRuntimeException;

import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClient;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.CoordinatorNotFoundException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.InvalidTxnStatusException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.MetaStoreHandlerNotExistsException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.TransactionNotFoundException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.naming.TopicName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.Collection;
import java.util.Map;

import static org.apache.flink.connector.pulsar.common.config.PulsarClientFactory.createClient;
import static org.apache.flink.connector.pulsar.common.utils.PulsarTransactionUtils.getTcClient;
import static org.apache.flink.util.Preconditions.checkNotNull;
import static org.apache.pulsar.common.naming.SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN;

/**
 * Committer implementation for {@link PulsarSink}.
 *
 * <p>The committer is responsible to finalize the Pulsar transactions by committing them.
 */
@Internal
public class PulsarCommitter implements Committer<PulsarCommittable>, Closeable {
    private static final Logger LOG = LoggerFactory.getLogger(PulsarCommitter.class);

    private final SinkConfiguration sinkConfiguration;
    private final long restoredCheckpointId;

    private PulsarClient pulsarClient;
    private PulsarTransactionAdmin pulsarAdmin;
    private TransactionCoordinatorClient coordinatorClient;

    public PulsarCommitter(
            SinkConfiguration sinkConfiguration, CommitterInitContext committerInitContext) {
        this.sinkConfiguration = checkNotNull(sinkConfiguration);
        this.restoredCheckpointId =
                committerInitContext == null
                        ? PulsarCommittable.NO_RESTORED_CHECKPOINT
                        : committerInitContext
                                .getRestoredCheckpointId()
                                .orElse(PulsarCommittable.NO_RESTORED_CHECKPOINT);
    }

    @Override
    @SuppressWarnings("java:S3776")
    public void commit(Collection<CommitRequest<PulsarCommittable>> requests)
            throws PulsarClientException {
        if (requests.isEmpty()) {
            return;
        }

        TransactionCoordinatorClient client = transactionCoordinatorClient();
        // A rolling upgrade can change the reported broker version between commit batches.
        Boolean supportsTransactionState = null;
        PulsarAdminException versionFailure = null;
        for (CommitRequest<PulsarCommittable> request : requests) {
            PulsarCommittable committable = request.getCommittable();
            if (committable.getVersion() == 1) {
                commitLegacyTransaction(request, client);
                continue;
            }
            if (committable.getLatestPublishedMessages().isEmpty()) {
                commitEmptyTransaction(request, client);
                continue;
            }
            TransactionCoordinatorClientException commitFailure = null;
            if (request.getNumberOfRetries() == 0
                    && committable.getWriterRestoredCheckpointId() == restoredCheckpointId) {
                try {
                    client.commit(committable.getTxnID());
                    continue;
                } catch (TransactionCoordinatorClientException e) {
                    if (e instanceof CoordinatorNotFoundException
                            || e instanceof MetaStoreHandlerNotExistsException) {
                        throw new FlinkRuntimeException(
                                "Failed to commit transaction " + committable.getTxnID(), e);
                    }
                    commitFailure = e;
                }
            }
            if (supportsTransactionState == null && versionFailure == null) {
                try {
                    supportsTransactionState = transactionAdmin().supportsTransactionState();
                } catch (PulsarAdminException e) {
                    versionFailure = e;
                    LOG.warn(
                            "Failed to determine the Pulsar broker version for this commit batch.",
                            e);
                }
            }
            if (versionFailure != null) {
                retryOrFailQuery(request, "Unable to determine the broker version", versionFailure);
            } else if (Boolean.TRUE.equals(supportsTransactionState)) {
                commitCurrentTransaction(request, client, commitFailure);
            } else if (commitFailure != null) {
                handleLegacyError(request, committable.getTxnID(), committable, commitFailure);
            } else {
                commitLegacyTransaction(request, client);
            }
        }
    }

    private void commitEmptyTransaction(
            CommitRequest<PulsarCommittable> request, TransactionCoordinatorClient client) {
        TxnID txnID = request.getCommittable().getTxnID();
        // A transaction without output has no observable message state. Its outcome is irrelevant
        // to the result, so a failure here must not make checkpoint recovery fail.
        try {
            client.commit(txnID);
        } catch (Exception e) {
            LOG.warn("Failed to commit empty transaction {}.", txnID, e);
            request.signalAlreadyCommitted();
        }
    }

    private void commitCurrentTransaction(
            CommitRequest<PulsarCommittable> request,
            TransactionCoordinatorClient client,
            TransactionCoordinatorClientException commitFailure) {
        PulsarCommittable committable = request.getCommittable();
        TxnID txnID = committable.getTxnID();
        Map<String, MessageIdPojo> latestMessages = committable.getLatestPublishedMessages();
        PulsarAdminException lastQueryFailure = null;
        for (Map.Entry<String, MessageIdPojo> entry : latestMessages.entrySet()) {
            String topic = entry.getKey();
            MessageIdPojo messageId = entry.getValue();
            TopicName topicName = TopicName.get(topic);
            String messageTopic =
                    messageId.getPartitionIndex() == -1 || topicName.isPartitioned()
                            ? topic
                            : topicName.getPartition(messageId.getPartitionIndex()).toString();

            final TransactionState state;
            try {
                state =
                        pulsarAdmin.getTransactionState(
                                messageTopic, messageId.getLedgerId(), messageId.getEntryId());
            } catch (PulsarAdminException e) {
                lastQueryFailure = e;
                LOG.warn("Failed to query message {} on topic {}.", messageId, messageTopic, e);
                continue;
            }

            if (state == TransactionState.ABORTED) {
                String message =
                        String.format(
                                "Transaction %s was aborted; messages: %s", txnID, latestMessages);
                LOG.warn(message);
                throw new FlinkRuntimeException(message);
            }

            if (state == TransactionState.UNCOMMITTED) {
                if (commitFailure != null) {
                    // This attempt already sent a commit. Recheck before resending on the retry.
                    handleCurrentTransactionError(request, txnID, commitFailure);
                    return;
                }
                try {
                    client.commit(txnID);
                } catch (Exception e) {
                    handleCurrentTransactionError(request, txnID, e);
                }
                return;
            }

            request.signalAlreadyCommitted();
            return;
        }

        retryOrFailQuery(request, "Unable to query messages", lastQueryFailure);
    }

    private void retryOrFailQuery(
            CommitRequest<PulsarCommittable> request, String message, PulsarAdminException cause) {
        int maxRecommitTimes = sinkConfiguration.getMaxRecommitTimes();
        if (request.getNumberOfRetries() < maxRecommitTimes) {
            request.retryLater();
        } else {
            PulsarCommittable committable = request.getCommittable();
            throw new FlinkRuntimeException(
                    String.format(
                            "%s for transaction %s after %d retries: %s",
                            message,
                            committable.getTxnID(),
                            maxRecommitTimes,
                            committable.getLatestPublishedMessages()),
                    cause);
        }
    }

    private void handleCurrentTransactionError(
            CommitRequest<PulsarCommittable> request, TxnID txnID, Exception e) {
        // InvalidTxnStatusException and TransactionNotFoundException can follow either commit
        // completion or an abort. Retry from the message-state lookup instead of assuming success.
        if (e instanceof TransactionCoordinatorClientException
                && !(e instanceof CoordinatorNotFoundException)
                && !(e instanceof MetaStoreHandlerNotExistsException)
                && request.getNumberOfRetries() < sinkConfiguration.getMaxRecommitTimes()) {
            LOG.warn(
                    "Failed to commit transaction {}; rechecking message state on retry.",
                    txnID,
                    e);
            request.retryLater();
            return;
        }

        // signalFailedWithKnownReason only discards the committable in Flink. Fail the operation
        // so output with an unconfirmed transaction outcome cannot be silently dropped.
        throw new FlinkRuntimeException(
                String.format(
                        "Failed to commit transaction %s after %d retries; its outcome could not be confirmed.",
                        txnID, request.getNumberOfRetries()),
                e);
    }

    private void commitLegacyTransaction(
            CommitRequest<PulsarCommittable> request, TransactionCoordinatorClient client) {
        PulsarCommittable committable = request.getCommittable();
        TxnID txnID = committable.getTxnID();
        LOG.debug("Start committing the Pulsar transaction {}", txnID);
        try {
            client.commit(txnID);
        } catch (Exception e) {
            handleLegacyError(request, txnID, committable, e);
        }
    }

    private void handleLegacyError(
            CommitRequest<PulsarCommittable> request,
            TxnID txnID,
            PulsarCommittable committable,
            Exception e) {
        if (e instanceof CoordinatorNotFoundException) {
            LOG.error(
                    "We couldn't find the Transaction Coordinator from Pulsar broker {}. "
                            + "Check your broker configuration.",
                    committable,
                    e);
            request.signalFailedWithKnownReason(e);
        } else if (e instanceof InvalidTxnStatusException) {
            LOG.error(
                    "Unable to commit transaction {} because it is in an invalid state.",
                    committable,
                    e);
            request.signalAlreadyCommitted();
        } else if (e instanceof TransactionNotFoundException) {
            if (request.getNumberOfRetries() == 0) {
                request.signalFailedWithKnownReason(e);
            } else {
                LOG.warn(
                        "Transaction {} was not found after retrying; treating it as committed.",
                        txnID,
                        e);
                request.signalAlreadyCommitted();
            }
        } else if (e instanceof MetaStoreHandlerNotExistsException) {
            LOG.error(
                    "We can't find the meta store handler for transaction {} in {}.",
                    committable,
                    TRANSACTION_COORDINATOR_ASSIGN,
                    e);
            request.signalFailedWithKnownReason(e);
        } else if (e instanceof TransactionCoordinatorClientException) {
            int maxRecommitTimes = sinkConfiguration.getMaxRecommitTimes();
            if (request.getNumberOfRetries() < maxRecommitTimes) {
                request.retryLater();
            } else {
                String message =
                        String.format(
                                "Failed to commit transaction %s after retrying %d times",
                                txnID, maxRecommitTimes);
                request.signalFailedWithKnownReason(new FlinkRuntimeException(message, e));
            }
        } else {
            LOG.error("Transaction {} encountered an unknown commit error.", committable, e);
            request.signalFailedWithUnknownReason(e);
        }
    }

    /**
     * Lazy initialize this backend Pulsar client. This committer may not be used in {@link
     * DeliveryGuarantee#NONE} and {@link DeliveryGuarantee#AT_LEAST_ONCE}. So we couldn't create
     * the Pulsar client at first.
     */
    private TransactionCoordinatorClient transactionCoordinatorClient()
            throws PulsarClientException {
        if (coordinatorClient == null) {
            PulsarClient client = createClient(sinkConfiguration);
            try {
                this.coordinatorClient = getTcClient(client);
                this.pulsarClient = client;
            } catch (RuntimeException e) {
                try {
                    client.close();
                } catch (Exception closeException) {
                    e.addSuppressed(closeException);
                }
                throw e;
            }
        }

        return coordinatorClient;
    }

    private PulsarTransactionAdmin transactionAdmin() throws PulsarClientException {
        if (pulsarAdmin == null) {
            pulsarAdmin = new PulsarTransactionAdmin(sinkConfiguration);
        }
        return pulsarAdmin;
    }

    @Override
    public void close() throws IOException {
        Exception closeException = null;
        if (pulsarClient != null) {
            try {
                pulsarClient.close();
            } catch (Exception e) {
                closeException = e;
            }
        }
        if (pulsarAdmin != null) {
            try {
                pulsarAdmin.close();
            } catch (Exception e) {
                if (closeException == null) {
                    closeException = e;
                } else {
                    closeException.addSuppressed(e);
                }
            }
        }
        if (closeException != null) {
            if (closeException instanceof IOException) {
                throw (IOException) closeException;
            }
            if (closeException instanceof RuntimeException) {
                throw (RuntimeException) closeException;
            }
            throw new IOException("Failed to close Pulsar committer resources.", closeException);
        }
    }
}
