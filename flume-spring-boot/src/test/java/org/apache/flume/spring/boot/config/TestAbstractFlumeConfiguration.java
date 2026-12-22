/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.flume.spring.boot.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.util.List;
import java.util.Map;
import org.apache.flume.Channel;
import org.apache.flume.ChannelSelector;
import org.apache.flume.SourceRunner;
import org.apache.flume.Transaction;
import org.apache.flume.channel.MemoryChannel;
import org.apache.flume.channel.ReplicatingChannelSelector;
import org.apache.flume.event.Event;
import org.apache.flume.event.EventBuilder;
import org.apache.flume.interceptor.Interceptor;
import org.apache.flume.source.SequenceGeneratorSource;
import org.junit.jupiter.api.Test;

class TestAbstractFlumeConfiguration {

    private static final class TestConfiguration extends AbstractFlumeConfiguration {}

    private static final class HeaderInterceptor implements Interceptor {

        @Override
        public void initialize() {}

        @Override
        public Event intercept(Event event) {
            event.getHeaders().put("intercepted", "true");
            return event;
        }

        @Override
        public List<Event> intercept(List<Event> events) {
            events.forEach(this::intercept);
            return events;
        }

        @Override
        public void close() {}
    }

    @Test
    void configureSourceAppliesInterceptors() {
        TestConfiguration configuration = new TestConfiguration();
        Channel channel = configuration.configureChannel("channel", MemoryChannel.class, Map.of());
        ChannelSelector selector = new ReplicatingChannelSelector();
        selector.setChannels(List.of(channel));
        SourceRunner runner = configuration.configureSource(
                "source", SequenceGeneratorSource.class, selector, List.of(new HeaderInterceptor()), Map.of());

        runner.getSource().getChannelProcessor().processEvent(EventBuilder.withBody(new byte[0]));

        Transaction transaction = channel.getTransaction();
        transaction.begin();
        Event event = channel.take();
        transaction.commit();
        transaction.close();
        assertNotNull(event);
        assertEquals("true", event.getHeaders().get("intercepted"));
    }
}
