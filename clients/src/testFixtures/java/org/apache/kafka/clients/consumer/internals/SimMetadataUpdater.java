/*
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
package org.apache.kafka.clients.consumer.internals;

import org.apache.kafka.clients.Metadata;
import org.apache.kafka.clients.MockClient;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.utils.Time;

import java.util.List;

/**
 * The metadata updater of a simulated consumer, in place of the one of {@code NetworkClient}
 * ({@code DefaultMetadataUpdater}): when the metadata is due for an update (requested, or older
 * than metadata.max.age.ms), the request that the metadata builds is answered by the simulated
 * brokers at once.
 * <p>
 * {@code DefaultMetadataUpdater#handleSuccessfulResponse} calls {@link MetadataResponse#errors()}
 * before it updates the metadata and clears the request in progress. The call throws when a
 * topic of the response has no name, which is how the brokers answer a request by topic id for
 * a topic that does not exist: the request stays in progress and the client never sends another
 * one. The updater stops in the same way.
 */
final class SimMetadataUpdater implements MockClient.MockMetadataUpdater {

    private final Metadata metadata;
    private final Time time;
    private final SimGroupConsumer consumer;
    private final SimGroupConsumer.Hooks hooks;
    private boolean stalled;

    SimMetadataUpdater(Metadata metadata, Time time, SimGroupConsumer consumer, SimGroupConsumer.Hooks hooks) {
        this.metadata = metadata;
        this.time = time;
        this.consumer = consumer;
        this.hooks = hooks;
    }

    /** Updates the metadata with the response of the bootstrap servers. */
    void bootstrap(MetadataResponse response) {
        metadata.updateWithCurrentRequestVersion(response, false, time.milliseconds());
    }

    @Override
    public List<Node> fetchNodes() {
        return metadata.fetch().nodes();
    }

    /**
     * A requested update proceeds at once, without the refresh backoff: the calls that wait for
     * the metadata block in the network client, which the model cannot do without the clock
     * moving.
     */
    @Override
    public boolean isUpdateNeeded() {
        return !stalled && (metadata.updateRequested() || metadata.timeToNextUpdate(time.milliseconds()) == 0);
    }

    @Override
    public void update(Time time, MockClient.MetadataUpdate update) {
        throw new UnsupportedOperationException("The simulated brokers answer the metadata requests");
    }

    @Override
    public void updateWithCurrentMetadata(Time time) {
        long nowMs = time.milliseconds();
        Metadata.MetadataRequestAndVersion request = metadata.newMetadataRequestAndVersion(nowMs);
        MetadataResponse response = hooks.metadataResponse(consumer, request.requestBuilder);
        try {
            response.errors();
        } catch (IllegalStateException e) {
            stalled = true;
            hooks.onMetadataUpdateStalled(consumer, request.requestBuilder, response, e);
            return;
        }
        metadata.update(request.requestVersion, response, request.isPartialUpdate, nowMs);
    }

    /** @return True if a metadata request never completed: the client sends no other one. */
    boolean stalled() {
        return stalled;
    }
}
