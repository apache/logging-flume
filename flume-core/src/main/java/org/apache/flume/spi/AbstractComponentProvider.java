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

/**
 * Base class for providers that map a fixed name to a component factory, usually a constructor reference.
 */
public abstract class AbstractComponentProvider<T> implements ComponentProvider<T> {

    private final String name;
    private final Supplier<? extends T> factory;

    /**
     * @param name the value of the {@code type} configuration property that selects this provider.
     * @param factory creates a new component on each call, such as {@code MyComponent::new}.
     */
    protected AbstractComponentProvider(String name, Supplier<? extends T> factory) {
        this.name = Objects.requireNonNull(name, "name");
        this.factory = Objects.requireNonNull(factory, "factory");
    }

    @Override
    public final String getName() {
        return name;
    }

    @Override
    public final T create() {
        return factory.get();
    }
}
