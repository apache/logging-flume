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
package org.apache.flume.channel.file.encryption.spi;

import java.util.Objects;
import java.util.function.Supplier;
import org.apache.flume.channel.file.encryption.KeyProvider;
import org.apache.flume.spi.ComponentProvider;

/**
 * Provides one key provider type, selected by the {@code encryption.keyProvider} property of the file channel.
 *
 * <p>Register implementations in
 * {@code META-INF/services/org.apache.flume.channel.file.encryption.spi.KeyProviderService}.</p>
 */
public interface KeyProviderService extends ComponentProvider<KeyProvider.Builder> {

    /**
     * Creates a provider with a fixed name and component factory.
     *
     * @param name the value of the {@code encryption.keyProvider} property that selects the provider.
     * @param factory creates a new component on each call.
     */
    static KeyProviderService of(String name, Supplier<? extends KeyProvider.Builder> factory) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(factory, "factory");
        return new KeyProviderService() {
            @Override
            public String getName() {
                return name;
            }

            @Override
            public KeyProvider.Builder create() {
                return factory.get();
            }
        };
    }
}
