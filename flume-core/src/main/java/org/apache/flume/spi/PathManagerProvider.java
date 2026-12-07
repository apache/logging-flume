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

import java.util.Objects;
import java.util.function.Supplier;
import org.apache.flume.formatter.output.PathManager;

/**
 * Provides one path manager type, selected by the {@code type} property of the path manager configuration.
 *
 * <p>Register implementations in {@code META-INF/services/org.apache.flume.spi.PathManagerProvider}.
 */
public interface PathManagerProvider extends ComponentProvider<PathManager.Builder> {

    /**
     * Creates a provider with a fixed name and component factory.
     *
     * @param name the value of the {@code type} configuration property that selects the provider.
     * @param factory creates a new component on each call.
     */
    static PathManagerProvider of(String name, Supplier<? extends PathManager.Builder> factory) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(factory, "factory");
        return new PathManagerProvider() {
            @Override
            public String getName() {
                return name;
            }

            @Override
            public PathManager.Builder create() {
                return factory.get();
            }
        };
    }
}
