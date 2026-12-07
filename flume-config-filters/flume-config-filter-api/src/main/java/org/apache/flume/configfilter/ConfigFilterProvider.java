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
package org.apache.flume.configfilter;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * Provides one configuration filter type, selected by the {@code type} property of the filter configuration.
 *
 * <p>Providers are discovered with {@link java.util.ServiceLoader}:
 * register implementations in {@code META-INF/services/org.apache.flume.configfilter.ConfigFilterProvider}.
 */
public interface ConfigFilterProvider {

    /**
     * Returns the value of the {@code type} configuration property that selects this provider.
     *
     * <p>Types are compared case-insensitively.
     */
    String getName();

    /**
     * Creates a new, unconfigured filter.
     *
     * <p>Each call must return a new instance.
     */
    ConfigFilter create();

    /**
     * Creates a provider with a fixed name and filter factory.
     *
     * @param name the value of the {@code type} configuration property that selects the provider.
     * @param factory creates a new filter on each call.
     */
    static ConfigFilterProvider of(String name, Supplier<? extends ConfigFilter> factory) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(factory, "factory");
        return new ConfigFilterProvider() {
            @Override
            public String getName() {
                return name;
            }

            @Override
            public ConfigFilter create() {
                return factory.get();
            }
        };
    }
}
