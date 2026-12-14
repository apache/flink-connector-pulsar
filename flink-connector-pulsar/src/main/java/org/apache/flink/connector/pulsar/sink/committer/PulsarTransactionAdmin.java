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

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.apache.flink.connector.pulsar.common.config.PulsarClientFactory.createAdminBuilder;
import static org.apache.pulsar.client.admin.internal.TopicsImpl.TXN_ABORTED;
import static org.apache.pulsar.client.admin.internal.TopicsImpl.TXN_CONSUMABLE;
import static org.apache.pulsar.client.admin.internal.TopicsImpl.TXN_UNCOMMITTED;

/**
 * Reads ledger-entry response headers before the admin client merges them with message properties.
 */
class PulsarTransactionAdmin extends PulsarAdminImpl {

    private static final Pattern BROKER_VERSION =
            Pattern.compile(
                    "v?(\\d{1,9})\\.(\\d{1,9})\\.(\\d{1,9})(?:\\.\\d+)*(?:-([\\w.-]+))?(?:\\+[\\w.-]+)?");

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

    boolean supportsTransactionState() throws PulsarAdminException {
        String version = brokers().getVersion();
        Matcher parts = BROKER_VERSION.matcher(version == null ? "" : version.trim());
        if (!parts.matches()) {
            throw new PulsarAdminException("Unrecognized Pulsar broker version: " + version);
        }
        int major = Integer.parseInt(parts.group(1));
        int minor = Integer.parseInt(parts.group(2));
        int patch = Integer.parseInt(parts.group(3));
        if (major != 4) {
            return major > 4;
        }
        // The per-transaction header semantics landed in 4.0.14 and 4.2.5, skipping 4.1.
        if (minor != 0 && minor != 2) {
            return minor > 2;
        }
        int firstFixedPatch = minor == 0 ? 14 : 5;
        return patch > firstFixedPatch || (patch == firstFixedPatch && parts.group(4) == null);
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
            // The topic owner can differ from the broker that answered the version request.
            // Only brokers with per-transaction semantics send the separate consumability header.
            // Its value describes topic visibility and does not determine the transaction outcome.
            booleanHeader(response, TXN_CONSUMABLE);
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
