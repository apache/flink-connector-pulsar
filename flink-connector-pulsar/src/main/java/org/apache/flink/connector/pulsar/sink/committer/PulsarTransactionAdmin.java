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

import org.apache.flink.connector.pulsar.sink.config.SinkConfiguration;

import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.BaseResource;
import org.apache.pulsar.client.admin.internal.PulsarAdminImpl;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.shade.javax.ws.rs.ProcessingException;
import org.apache.pulsar.shade.javax.ws.rs.client.WebTarget;
import org.apache.pulsar.shade.javax.ws.rs.core.Response;

import static org.apache.flink.connector.pulsar.common.config.PulsarClientFactory.createAdminBuilder;
import static org.apache.pulsar.client.admin.internal.TopicsImpl.TXN_ABORTED;
import static org.apache.pulsar.client.admin.internal.TopicsImpl.TXN_UNCOMMITTED;

/**
 * Reads ledger-entry response headers before the admin client merges them with message properties.
 */
class PulsarTransactionAdmin extends PulsarAdminImpl {

    enum TransactionState {
        ABORTED,
        UNCOMMITTED,
        COMMITTED
    }

    PulsarTransactionAdmin(SinkConfiguration configuration) throws PulsarClientException {
        this(createAdminBuilder(configuration).getConf());
    }

    private PulsarTransactionAdmin(ClientConfigurationData config) throws PulsarClientException {
        super(config.getServiceUrl(), config, null);
    }

    TransactionState getTransactionState(String topic, long ledgerId, long entryId)
            throws PulsarAdminException {
        TopicName name = TopicName.get(topic);
        WebTarget target =
                root.path(name.isV2() ? "/admin/v2" : "/admin")
                        .path(name.getRestPath())
                        .path("ledger")
                        .path(Long.toString(ledgerId))
                        .path("entry")
                        .path(Long.toString(entryId));

        BaseResource topics = (BaseResource) topics();
        try (Response response = topics.request(target).get()) {
            if (response.getStatus() != Response.Status.OK.getStatusCode()) {
                throw topics.getApiException(response);
            }
            boolean aborted = booleanHeader(response, TXN_ABORTED);
            boolean uncommitted = booleanHeader(response, TXN_UNCOMMITTED);
            if (aborted) {
                return TransactionState.ABORTED;
            }
            return uncommitted ? TransactionState.UNCOMMITTED : TransactionState.COMMITTED;
        } catch (ProcessingException e) {
            throw BaseResource.getApiException(e);
        }
    }

    private static boolean booleanHeader(Response response, String name)
            throws PulsarAdminException {
        String value = response.getHeaderString(name);
        if ("true".equalsIgnoreCase(value)) {
            return true;
        }
        if ("false".equalsIgnoreCase(value)) {
            return false;
        }
        throw new PulsarAdminException(
                "Expected a boolean transaction response header " + name + ", got: " + value);
    }
}
