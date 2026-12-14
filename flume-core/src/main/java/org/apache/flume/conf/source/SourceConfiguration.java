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
package org.apache.flume.conf.source;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.flume.Context;
import org.apache.flume.conf.BasicConfigurationConstants;
import org.apache.flume.conf.ComponentConfiguration;
import org.apache.flume.conf.ComponentConfigurationFactory;
import org.apache.flume.conf.ConfigurationException;
import org.apache.flume.conf.FlumeConfiguration;
import org.apache.flume.conf.FlumeConfigurationError;
import org.apache.flume.conf.FlumeConfigurationError.ErrorOrWarning;
import org.apache.flume.conf.FlumeConfigurationErrorType;
import org.apache.flume.conf.channel.ChannelSelectorConfiguration;

public class SourceConfiguration extends ComponentConfiguration {
    protected Set<String> channels;
    protected ChannelSelectorConfiguration selectorConf;

    public SourceConfiguration(String componentName) {
        super(componentName);
        channels = new HashSet<String>();
    }

    public Set<String> getChannels() {
        return channels;
    }

    public ChannelSelectorConfiguration getSelectorConfiguration() {
        return selectorConf;
    }

    public void configure(Context context) throws ConfigurationException {
        super.configure(context);
        try {
            String channelList = context.getString(BasicConfigurationConstants.CONFIG_CHANNELS);
            if (channelList != null) {
                this.channels = new HashSet<String>(Arrays.asList(channelList.split("\\s+")));
            }
            if (channels.isEmpty()) {
                errors.add(new FlumeConfigurationError(
                        componentName,
                        ComponentType.CHANNEL.getComponentType(),
                        FlumeConfigurationErrorType.PROPERTY_VALUE_NULL,
                        ErrorOrWarning.ERROR));
                throw new ConfigurationException("No channels set for " + this.getComponentName());
            }
            Map<String, String> selectorParams =
                    context.getSubProperties(BasicConfigurationConstants.CONFIG_SOURCE_CHANNELSELECTOR_PREFIX);
            Context selectorContext = new Context();
            selectorContext.putAll(selectorParams);
            // A custom configuration class, if any
            String config = selectorContext.getString(BasicConfigurationConstants.CONFIG_CONFIG);
            this.selectorConf = (ChannelSelectorConfiguration) ComponentConfigurationFactory.create(
                    ComponentType.CHANNELSELECTOR.getComponentType(), config, ComponentType.CHANNELSELECTOR);
            selectorConf.setChannels(channels);
            selectorConf.configure(selectorContext);
        } catch (Exception e) {
            errors.add(new FlumeConfigurationError(
                    componentName,
                    ComponentType.CHANNELSELECTOR.getComponentType(),
                    FlumeConfigurationErrorType.CONFIG_ERROR,
                    ErrorOrWarning.ERROR));
            throw new ConfigurationException("Failed to configure component!", e);
        }
    }

    @Override
    public String toString(int indentCount) {
        String basicStr = super.toString(indentCount);
        StringBuilder sb = new StringBuilder();
        sb.append(basicStr).append("CHANNELS:");
        for (String channel : this.channels) {
            sb.append(FlumeConfiguration.INDENTSTEP).append(channel).append(FlumeConfiguration.NEWLINE);
        }
        return sb.toString();
    }
}
