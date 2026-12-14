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
package org.apache.flume.conf.sink;

import org.apache.flume.Context;
import org.apache.flume.conf.ComponentConfiguration;
import org.apache.flume.conf.ConfigurationException;
import org.apache.flume.conf.FlumeConfiguration;
import org.apache.flume.conf.FlumeConfigurationError;
import org.apache.flume.conf.FlumeConfigurationError.ErrorOrWarning;
import org.apache.flume.conf.FlumeConfigurationErrorType;

public class SinkConfiguration extends ComponentConfiguration {

    protected String channel;

    public SinkConfiguration(String componentName) {
        super(componentName);
    }

    public String getChannel() {
        return channel;
    }

    public void getChannel(String channel) {
        this.channel = channel;
    }

    public void configure(Context context) throws ConfigurationException {
        super.configure(context);
        this.channel = context.getString("channel");
        if (this.channel == null || this.channel.isEmpty()) {
            errors.add(new FlumeConfigurationError(
                    componentName, "channel", FlumeConfigurationErrorType.PROPERTY_VALUE_NULL, ErrorOrWarning.ERROR));
            throw new ConfigurationException("No channel configured for sink: " + this.getComponentName());
        }
    }

    @Override
    public String toString(int indentCount) {
        String basicStr = super.toString(indentCount);
        StringBuilder sb = new StringBuilder();
        sb.append(basicStr)
                .append(FlumeConfiguration.INDENTSTEP)
                .append("CHANNEL:")
                .append(this.channel)
                .append(FlumeConfiguration.NEWLINE);
        return sb.toString();
    }
}
