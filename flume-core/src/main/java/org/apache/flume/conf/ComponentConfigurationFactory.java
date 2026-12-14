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

import org.apache.flume.conf.ComponentConfiguration.ComponentType;
import org.apache.flume.conf.channel.ChannelConfiguration;
import org.apache.flume.conf.channel.ChannelSelectorConfiguration;
import org.apache.flume.conf.configfilter.ConfigFilterConfiguration;
import org.apache.flume.conf.sink.SinkConfiguration;
import org.apache.flume.conf.sink.SinkGroupConfiguration;
import org.apache.flume.conf.sink.SinkProcessorConfiguration;
import org.apache.flume.conf.source.SourceConfiguration;

public class ComponentConfigurationFactory {

    /**
     * Creates the configuration that validates a component.
     *
     * @param name the name of the component.
     * @param configClass the value of the {@code config} property of the component:
     *                    the fully qualified name of a custom configuration class,
     *                    or {@code null} to use the generic configuration of the component kind.
     * @param component the kind of the component.
     * @return a new configuration.
     * @throws ConfigurationException if the custom configuration class cannot be instantiated.
     */
    public static ComponentConfiguration create(String name, String configClass, ComponentType component)
            throws ConfigurationException {
        Class<? extends ComponentConfiguration> baseClass = getBaseClass(component);
        boolean custom = configClass != null && !configClass.isEmpty();
        try {
            Class<? extends ComponentConfiguration> clazz =
                    custom ? Class.forName(configClass).asSubclass(baseClass) : baseClass;
            return clazz.getConstructor(String.class).newInstance(name);
        } catch (ReflectiveOperationException | ClassCastException | LinkageError e) {
            throw new ConfigurationException(
                    "Could not create configuration " + (custom ? configClass : baseClass.getName()) + " of "
                            + component.getComponentType() + " " + name + ": " + e,
                    e);
        }
    }

    private static Class<? extends ComponentConfiguration> getBaseClass(ComponentType component)
            throws ConfigurationException {
        return switch (component) {
            case SOURCE -> SourceConfiguration.class;
            case CONFIG_FILTER -> ConfigFilterConfiguration.class;
            case SINK -> SinkConfiguration.class;
            case CHANNEL -> ChannelConfiguration.class;
            case SINK_PROCESSOR -> SinkProcessorConfiguration.class;
            case CHANNELSELECTOR -> ChannelSelectorConfiguration.class;
            case SINKGROUP -> SinkGroupConfiguration.class;
            default ->
                throw new ConfigurationException("Cannot create the configuration of component kind " + component);
        };
    }
}
