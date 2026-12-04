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
package org.apache.flume.conf;

import java.util.Locale;
import java.util.function.Function;
import org.apache.flume.FlumeException;
import org.apache.flume.conf.ComponentConfiguration.ComponentType;
import org.apache.flume.conf.channel.ChannelConfiguration.ChannelConfigurationType;
import org.apache.flume.conf.channel.ChannelSelectorConfiguration;
import org.apache.flume.conf.configfilter.ConfigFilterConfiguration.ConfigFilterConfigurationType;
import org.apache.flume.conf.sink.SinkConfiguration.SinkConfigurationType;
import org.apache.flume.conf.sink.SinkGroupConfiguration;
import org.apache.flume.conf.sink.SinkProcessorConfiguration.SinkProcessorConfigurationType;
import org.apache.flume.conf.source.SourceConfiguration.SourceConfigurationType;

public class ComponentConfigurationFactory {

    @SuppressWarnings("unchecked")
    public static ComponentConfiguration create(String name, String type, ComponentType component)
            throws ConfigurationException {
        Class<? extends ComponentConfiguration> confType = null;

        if (type == null) {
            throw new ConfigurationException("Cannot create component without knowing its type!");
        }
        try {
            confType = (Class<? extends ComponentConfiguration>) Class.forName(type);
            return confType.getConstructor(String.class).newInstance(type);
        } catch (Exception ignored) {
            try {
                type = type.toUpperCase(Locale.ENGLISH);
                switch (component) {
                    case SOURCE:
                        return SourceConfigurationType.valueOf(type.toUpperCase(Locale.ENGLISH))
                                .getConfiguration(name);
                    case CONFIG_FILTER:
                        return ConfigFilterConfigurationType.valueOf(type.toUpperCase(Locale.ENGLISH))
                                .getConfiguration(name);
                    case SINK:
                        return SinkConfigurationType.valueOf(type.toUpperCase(Locale.ENGLISH))
                                .getConfiguration(name);
                    case CHANNEL:
                        return ChannelConfigurationType.valueOf(type.toUpperCase(Locale.ENGLISH))
                                .getConfiguration(name);
                    case SINK_PROCESSOR:
                        return SinkProcessorConfigurationType.valueOf(type.toUpperCase(Locale.ENGLISH))
                                .getConfiguration(name);
                    case CHANNELSELECTOR:
                        return new ChannelSelectorConfiguration(name);
                    case SINKGROUP:
                        return new SinkGroupConfiguration(name);
                    default:
                        throw new ConfigurationException(
                                "Cannot create configuration. Unknown Type specified: " + type);
                }
            } catch (ConfigurationException e) {
                throw e;
            } catch (Exception e) {
                throw new ConfigurationException(
                        "Could not create configuration! " + " Due to "
                                + e.getClass().getSimpleName() + ": " + e.getMessage(),
                        e);
            }
        }
    }

    /**
     * Returns the configuration type that validates the configuration of a component.
     *
     * @param type the {@code type} property of the component: a provider name or a component class name.
     * @param getProviderName returns the name of the provider selected by a type, or throws {@link FlumeException}.
     * @param configurationTypes the configuration types of the component kind.
     * @return the name of the configuration type, or {@code null} if the type does not select a provider
     * associated with a configuration type, e.g. if it is a class name.
     */
    public static <E extends Enum<E>> String getConfigurationType(
            String type, Function<String, String> getProviderName, Class<E> configurationTypes) {
        if (type == null) {
            return null;
        }
        String providerName;
        try {
            providerName = getProviderName.apply(type);
        } catch (FlumeException e) {
            return null;
        }
        String name = providerName.toUpperCase(Locale.ROOT);
        for (E value : configurationTypes.getEnumConstants()) {
            if (value.name().equals(name) && !"OTHER".equals(name)) {
                return name;
            }
        }
        return null;
    }
}
