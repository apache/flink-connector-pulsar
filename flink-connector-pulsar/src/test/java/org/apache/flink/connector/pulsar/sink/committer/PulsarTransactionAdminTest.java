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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.pulsar.sink.committer.PulsarTransactionAdmin.TransactionState;
import org.apache.flink.connector.pulsar.sink.config.SinkConfiguration;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import static org.apache.flink.connector.pulsar.common.config.PulsarOptions.PULSAR_ADMIN_URL;
import static org.apache.flink.connector.pulsar.common.config.PulsarOptions.PULSAR_AUTH_PARAMS;
import static org.apache.flink.connector.pulsar.common.config.PulsarOptions.PULSAR_AUTH_PLUGIN_CLASS_NAME;
import static org.apache.pulsar.client.admin.internal.TopicsImpl.TXN_ABORTED;
import static org.apache.pulsar.client.admin.internal.TopicsImpl.TXN_CONSUMABLE;
import static org.apache.pulsar.client.admin.internal.TopicsImpl.TXN_UNCOMMITTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Exercises the broker version and authenticated ledger-entry requests against a local endpoint.
 */
class PulsarTransactionAdminTest {

    private static final String TOPIC = "persistent://tenant/ns/topic-partition-1";

    private HttpServer server;
    private PulsarTransactionAdmin admin;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        Configuration configuration = new Configuration();
        configuration.set(PULSAR_ADMIN_URL, "http://127.0.0.1:" + server.getAddress().getPort());
        configuration.set(PULSAR_AUTH_PLUGIN_CLASS_NAME, AuthenticationToken.class.getName());
        configuration.set(PULSAR_AUTH_PARAMS, "token:test-token");
        admin = new PulsarTransactionAdmin(new SinkConfiguration(configuration));
    }

    @AfterEach
    void tearDown() {
        try {
            if (admin != null) {
                admin.close();
            }
        } finally {
            if (server != null) {
                server.stop(0);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
        "3.0.0,false",
        "4.0.9,false",
        "4.0.13,false",
        "4.0.14-rc1,false",
        "4.0.14,true",
        "4.0.15,true",
        "4.1.3,false",
        "4.2.4,false",
        "4.2.5-SNAPSHOT,false",
        "4.2.5,true",
        "4.2.10,true",
        "4.0.14.1,true",
        "4.2.5+build.1,true",
        "5.0.0,true"
    })
    void detectsBrokerSupport(String version, boolean expected) throws Exception {
        respondWithVersion(version);
        assertThat(admin.supportsTransactionState()).isEqualTo(expected);
    }

    @Test
    void rejectsUnrecognizedBrokerVersion() {
        respondWithVersion("unknown");
        assertThatThrownBy(admin::supportsTransactionState)
                .isInstanceOf(PulsarAdminException.class)
                .hasMessageContaining("unknown");
    }

    private void respondWithVersion(String version) {
        server.createContext(
                "/admin/v2/brokers/version",
                exchange -> {
                    try {
                        byte[] body = version.getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, body.length);
                        exchange.getResponseBody().write(body);
                    } finally {
                        exchange.close();
                    }
                });
    }

    @ParameterizedTest
    @CsvSource({"false,true,UNCOMMITTED", "true,false,ABORTED", "false,false,COMMITTED"})
    void usesOnlyBrokerHeaders(String aborted, String uncommitted, TransactionState expected)
            throws Exception {
        respond(200, aborted, uncommitted, "false");
        assertThat(admin.getTransactionState(TOPIC, 10, 20)).isEqualTo(expected);
    }

    @ParameterizedTest
    @CsvSource({",false", "false,", "invalid,false", "false,'true,false'"})
    void rejectsMissingOrInvalidStateHeaders(String aborted, String uncommitted) {
        respond(200, aborted, uncommitted, "true");
        assertThatThrownBy(() -> admin.getTransactionState(TOPIC, 10, 20))
                .isInstanceOf(PulsarAdminException.class)
                .hasMessageContaining("transaction response header");
    }

    @Test
    void rejectsOldTopicOwnerHeadersDuringARollingUpgrade() throws Exception {
        respondWithVersion("4.0.14");
        respond(200, "false", "true", null);
        assertThat(admin.supportsTransactionState()).isTrue();
        assertThatThrownBy(() -> admin.getTransactionState(TOPIC, 10, 20))
                .isInstanceOf(PulsarAdminException.class)
                .hasMessageContaining(TXN_CONSUMABLE);
    }

    @Test
    void rejectsErrorResponsesEvenWithValidHeaders() {
        respond(404, "false", "false", "true");
        assertThatThrownBy(() -> admin.getTransactionState(TOPIC, 10, 20))
                .isInstanceOf(PulsarAdminException.NotFoundException.class);
    }

    private void respond(int status, String aborted, String uncommitted, String consumable) {
        server.createContext(
                "/admin/v2/persistent/tenant/ns/topic-partition-1/ledger/10/entry/20",
                exchange -> {
                    try {
                        if (!"Bearer test-token"
                                .equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                            exchange.sendResponseHeaders(401, -1);
                            return;
                        }
                        Headers headers = exchange.getResponseHeaders();
                        if (aborted != null) {
                            headers.set(TXN_ABORTED, aborted);
                        }
                        if (uncommitted != null) {
                            headers.set(TXN_UNCOMMITTED, uncommitted);
                        }
                        if (consumable != null) {
                            headers.set(TXN_CONSUMABLE, consumable);
                        }
                        headers.set(
                                "X-Pulsar-PROPERTY",
                                "{\"X-Pulsar-txn-aborted\":\"true\",\"X-Pulsar-txn-uncommitted\":\"false\"}");
                        exchange.sendResponseHeaders(status, -1);
                    } finally {
                        exchange.close();
                    }
                });
    }
}
