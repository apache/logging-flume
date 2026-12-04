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
package org.apache.flume.spi;

import static org.junit.Assert.assertEquals;

import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;
import org.apache.flume.channel.LoadBalancingChannelSelector;
import org.apache.flume.channel.MemoryChannel;
import org.apache.flume.channel.MultiplexingChannelSelector;
import org.apache.flume.channel.ReplicatingChannelSelector;
import org.apache.flume.channel.RoutableProxyChannelSelector;
import org.apache.flume.formatter.output.DefaultPathManager;
import org.apache.flume.formatter.output.RollTimePathManager;
import org.apache.flume.interceptor.HostInterceptor;
import org.apache.flume.interceptor.RegexExtractorInterceptor;
import org.apache.flume.interceptor.RegexFilteringInterceptor;
import org.apache.flume.interceptor.RemoveHeaderInterceptor;
import org.apache.flume.interceptor.SearchAndReplaceInterceptor;
import org.apache.flume.interceptor.StaticInterceptor;
import org.apache.flume.interceptor.TimestampInterceptor;
import org.apache.flume.serialization.BodyTextEventSerializer;
import org.apache.flume.serialization.HeaderAndBodyTextEventSerializer;
import org.apache.flume.serialization.LineDeserializer;
import org.apache.flume.sink.DefaultSinkProcessor;
import org.apache.flume.sink.FailoverSinkProcessor;
import org.apache.flume.sink.LoadBalancingSinkProcessor;
import org.apache.flume.sink.LoggerSink;
import org.apache.flume.sink.NullSink;
import org.apache.flume.sink.RollingFileSink;
import org.apache.flume.source.ExecSource;
import org.apache.flume.source.NetcatSource;
import org.apache.flume.source.SequenceGeneratorSource;
import org.junit.Test;

/**
 * Checks the names and classes of the providers in {@code flume-core}.
 *
 * <p>The names are part of the configuration format and must not change.
 */
public class TestCoreComponentProviders {

    @Test
    public void sources() {
        check(
                SourceProvider.class,
                Map.of(
                        "exec", ExecSource.class,
                        "netcat", NetcatSource.class,
                        "seq", SequenceGeneratorSource.class));
    }

    @Test
    public void sinks() {
        check(
                SinkProvider.class,
                Map.of("file_roll", RollingFileSink.class, "logger", LoggerSink.class, "null", NullSink.class));
    }

    @Test
    public void channels() {
        check(ChannelProvider.class, Map.of("memory", MemoryChannel.class));
    }

    @Test
    public void channelSelectors() {
        check(
                ChannelSelectorProvider.class,
                Map.of(
                        "load_balancing", LoadBalancingChannelSelector.class,
                        "multiplexing", MultiplexingChannelSelector.class,
                        "replicating", ReplicatingChannelSelector.class,
                        "routable_proxy", RoutableProxyChannelSelector.class));
    }

    @Test
    public void sinkProcessors() {
        check(
                SinkProcessorProvider.class,
                Map.of(
                        "default", DefaultSinkProcessor.class,
                        "failover", FailoverSinkProcessor.class,
                        "load_balance", LoadBalancingSinkProcessor.class));
    }

    @Test
    public void interceptors() {
        check(
                InterceptorProvider.class,
                Map.of(
                        "host", HostInterceptor.Builder.class,
                        "regex_extractor", RegexExtractorInterceptor.Builder.class,
                        "regex_filter", RegexFilteringInterceptor.Builder.class,
                        "remove_header", RemoveHeaderInterceptor.Builder.class,
                        "search_replace", SearchAndReplaceInterceptor.Builder.class,
                        "static", StaticInterceptor.Builder.class,
                        "timestamp", TimestampInterceptor.Builder.class));
    }

    @Test
    public void eventSerializers() {
        check(
                EventSerializerProvider.class,
                Map.of(
                        "header_and_text", HeaderAndBodyTextEventSerializer.Builder.class,
                        "text", BodyTextEventSerializer.Builder.class));
    }

    @Test
    public void eventDeserializers() {
        check(EventDeserializerProvider.class, Map.of("line", LineDeserializer.Builder.class));
    }

    @Test
    public void pathManagers() {
        check(
                PathManagerProvider.class,
                Map.of("default", DefaultPathManager.Builder.class, "rolltime", RollTimePathManager.Builder.class));
    }

    private static <P extends ComponentProvider<?>> void check(Class<P> providerType, Map<String, Class<?>> expected) {
        Map<String, Class<?>> actual = new HashMap<>();
        for (P provider : ServiceLoader.load(providerType)) {
            actual.put(provider.getName(), provider.create().getClass());
        }
        assertEquals(providerType.getSimpleName(), expected, actual);
    }
}
