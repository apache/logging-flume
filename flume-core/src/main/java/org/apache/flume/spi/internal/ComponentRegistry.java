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
package org.apache.flume.spi.internal;

import java.lang.reflect.Constructor;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.TreeMap;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.flume.FlumeException;
import org.apache.flume.spi.ComponentProvider;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Resolves the {@code type} configuration property of one component kind to a component provider.
 *
 * <p>A type is either the name of a provider registered through {@link ServiceLoader},
 * compared case-insensitively,
 * or the fully qualified name of a component class with a public no-argument constructor.
 * Only the latter are created through reflection.
 *
 * @param <P> the service interface of the component kind, such as {@link org.apache.flume.spi.SourceProvider}.
 * @param <T> the class all components of this kind extend.
 */
public final class ComponentRegistry<P, T> {

    private static final Logger LOGGER = LogManager.getLogger();

    private final Class<P> providerType;
    private final Function<? super P, String> nameOf;
    private final Function<? super P, ? extends T> factory;
    private final BiFunction<String, Supplier<T>, ? extends P> providerOf;
    private final Class<T> componentType;
    private final String kind;
    private final Function<String, String> legacyAliases;

    private volatile Providers<P> providers;

    private ComponentRegistry(
            final Class<P> providerType,
            final Function<? super P, String> nameOf,
            final Function<? super P, ? extends T> factory,
            final BiFunction<String, Supplier<T>, ? extends P> providerOf,
            final Class<T> componentType,
            final String kind,
            final Function<String, String> legacyAliases) {
        this.providerType = Objects.requireNonNull(providerType, "providerType");
        this.nameOf = Objects.requireNonNull(nameOf, "nameOf");
        this.factory = Objects.requireNonNull(factory, "factory");
        this.providerOf = Objects.requireNonNull(providerOf, "providerOf");
        this.componentType = Objects.requireNonNull(componentType, "componentType");
        this.kind = Objects.requireNonNull(kind, "kind");
        this.legacyAliases = Objects.requireNonNull(legacyAliases, "legacyAliases");
    }

    /**
     * Creates a registry for a provider interface that extends {@link ComponentProvider}.
     *
     * @param providerType the service interface of this component kind, such as {@link org.apache.flume.spi.SourceProvider}.
     * @param providerOf creates a provider from a name and a component factory, such as {@link SourceProvider#of}.
     * @param componentType the class all components of this kind extend.
     * @param kind a human-readable name of the component kind, used in error messages.
     */
    public static <P extends ComponentProvider<T>, T> ComponentRegistry<P, T> of(
            final Class<P> providerType,
            final BiFunction<String, Supplier<T>, ? extends P> providerOf,
            final Class<T> componentType,
            final String kind) {
        return new ComponentRegistry<>(
                providerType, P::getName, P::create, providerOf, componentType, kind, type -> null);
    }

    /**
     * Creates a registry for a provider interface that extends {@link ComponentProvider},
     * which also accepts the aliases of a legacy type enum.
     *
     * @param legacyAliases maps a type to a class name, or {@code null} if the type is not a legacy alias.
     * @deprecated Legacy aliases will be removed together with the type enums.
     * @see #of(Class, BiFunction, Class, String)
     */
    @Deprecated
    public static <P extends ComponentProvider<T>, T> ComponentRegistry<P, T> of(
            final Class<P> providerType,
            final BiFunction<String, Supplier<T>, ? extends P> providerOf,
            final Class<T> componentType,
            final String kind,
            final Function<String, String> legacyAliases) {
        return new ComponentRegistry<>(
                providerType, P::getName, P::create, providerOf, componentType, kind, legacyAliases);
    }

    /**
     * Creates a registry for a provider interface that does not extend {@link ComponentProvider}.
     *
     * <p>Used by component kinds whose API module does not depend on {@code flume-core},
     * such as {@code org.apache.flume.configfilter.ConfigFilterProvider}.
     *
     * @param providerType the service interface of this component kind.
     * @param nameOf returns the name of a provider.
     * @param factory creates a new component with a provider.
     * @param providerOf creates a provider from a name and a component factory.
     * @param componentType the class all components of this kind extend.
     * @param kind a human-readable name of the component kind, used in error messages.
     */
    public static <P, T> ComponentRegistry<P, T> of(
            final Class<P> providerType,
            final Function<? super P, String> nameOf,
            final Function<? super P, ? extends T> factory,
            final BiFunction<String, Supplier<T>, ? extends P> providerOf,
            final Class<T> componentType,
            final String kind) {
        return new ComponentRegistry<>(providerType, nameOf, factory, providerOf, componentType, kind, type -> null);
    }

    /**
     * Creates a registry for a provider interface that does not extend {@link ComponentProvider},
     * which also accepts the aliases of a legacy type enum.
     *
     * @param legacyAliases maps a type to a class name, or {@code null} if the type is not a legacy alias.
     * @deprecated Legacy aliases will be removed together with the type enums.
     * @see #of(Class, Function, Function, BiFunction, Class, String)
     */
    @Deprecated
    public static <P, T> ComponentRegistry<P, T> of(
            final Class<P> providerType,
            final Function<? super P, String> nameOf,
            final Function<? super P, ? extends T> factory,
            final BiFunction<String, Supplier<T>, ? extends P> providerOf,
            final Class<T> componentType,
            final String kind,
            final Function<String, String> legacyAliases) {
        return new ComponentRegistry<>(providerType, nameOf, factory, providerOf, componentType, kind, legacyAliases);
    }

    /**
     * Returns the provider selected by a type.
     *
     * <p>If the type is not the name of a registered provider, it must be the fully qualified name of a component
     * class: the returned provider is named after the class and creates components through its public
     * no-argument constructor.
     *
     * @throws FlumeException if the type is unknown, ambiguous or does not select a component of this kind.
     */
    public P getProvider(final String type) throws FlumeException {
        Objects.requireNonNull(type, "type");
        final Providers<P> current = getProviders();
        final String name = type.toLowerCase(Locale.ROOT);
        final String conflict = current.conflicts.get(name);
        if (conflict != null) {
            throw new FlumeException(conflict);
        }
        final P registered = current.byName.get(name);
        if (registered != null) {
            return registered;
        }
        final String legacyClassName = legacyAliases.apply(type);
        final String className = legacyClassName != null ? legacyClassName : type;
        final Class<?> clazz;
        try {
            clazz = Class.forName(className, true, ComponentRegistry.class.getClassLoader());
        } catch (final ClassNotFoundException | LinkageError e) {
            throw new FlumeException(
                    "Unknown " + kind + " type " + type + ": add the artifact that provides it, or use one of "
                            + current.byName.keySet(),
                    e);
        }
        if (!componentType.isAssignableFrom(clazz)) {
            throw new FlumeException("The " + kind + " type " + type + " selects " + clazz.getName()
                    + ", which does not implement " + componentType.getName());
        }
        return providerOf.apply(clazz.getName(), constructorOf(clazz.asSubclass(componentType)));
    }

    /**
     * Creates a new component of the given type.
     *
     * @throws FlumeException if the type is unknown or the component cannot be created.
     */
    public T create(final String type) throws FlumeException {
        final P provider = getProvider(type);
        final T component;
        try {
            component = factory.apply(provider);
        } catch (final FlumeException e) {
            throw e;
        } catch (final RuntimeException | LinkageError e) {
            throw new FlumeException("Unable to create " + kind + " of type " + type, e);
        }
        if (component == null) {
            throw new FlumeException(
                    "The " + kind + " provider " + provider.getClass().getName() + " returned null");
        }
        return component;
    }

    private Supplier<T> constructorOf(final Class<? extends T> componentClass) {
        return () -> {
            try {
                final Constructor<? extends T> constructor = componentClass.getConstructor();
                return constructor.newInstance();
            } catch (final ReflectiveOperationException | RuntimeException e) {
                throw new FlumeException("Unable to create " + kind + " of class " + componentClass.getName(), e);
            }
        };
    }

    private Providers<P> getProviders() {
        Providers<P> current = providers;
        if (current == null) {
            current = loadProviders();
            providers = current;
        }
        return current;
    }

    private Providers<P> loadProviders() {
        final Map<String, P> byName = new TreeMap<>();
        final Map<String, String> conflicts = new HashMap<>();
        final Iterator<P> iterator = ServiceLoader.load(providerType, ComponentRegistry.class.getClassLoader())
                .iterator();
        while (true) {
            final P provider;
            final String name;
            try {
                if (!iterator.hasNext()) {
                    break;
                }
                provider = iterator.next();
                name = nameOf.apply(provider).toLowerCase(Locale.ROOT);
            } catch (final ServiceConfigurationError | LinkageError e) {
                // A broken provider must not prevent the other ones from loading
                LOGGER.warn("Skipping a {} provider that failed to load.", kind, e);
                continue;
            }
            final P previous = byName.putIfAbsent(name, provider);
            if (previous != null) {
                // Fail only when the ambiguous type is used
                final String message = "The " + kind + " type " + name + " is provided by both "
                        + previous.getClass().getName() + " and "
                        + provider.getClass().getName();
                LOGGER.error(message);
                conflicts.put(name, message);
            }
        }
        return new Providers<>(Collections.unmodifiableMap(byName), Collections.unmodifiableMap(conflicts));
    }

    private record Providers<P>(Map<String, P> byName, Map<String, String> conflicts) {}
}
