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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.concurrent.Callable;
import java.util.function.Supplier;
import org.apache.flume.FlumeException;
import org.apache.flume.spi.AbstractComponentProvider;
import org.apache.flume.spi.ComponentProvider;
import org.junit.Test;

public class TestComponentRegistry {

    /** Test-only component kind, registered in {@code META-INF/services}. */
    public interface FakeProvider extends ComponentProvider<Runnable> {

        static FakeProvider of(String name, Supplier<? extends Runnable> factory) {
            return new FakeProvider() {
                @Override
                public String getName() {
                    return name;
                }

                @Override
                public Runnable create() {
                    return factory.get();
                }
            };
        }
    }

    public static final class FakeComponent implements Runnable {
        @Override
        public void run() {}
    }

    public static final class OtherFakeComponent implements Runnable {
        @Override
        public void run() {}
    }

    public static final class UnregisteredComponent implements Runnable {
        @Override
        public void run() {}
    }

    public static final class FakeProviderOne extends AbstractComponentProvider<Runnable> implements FakeProvider {
        public FakeProviderOne() {
            super("One", FakeComponent::new);
        }
    }

    public static final class DuplicateProviderA extends AbstractComponentProvider<Runnable> implements FakeProvider {
        public DuplicateProviderA() {
            super("duplicate", FakeComponent::new);
        }
    }

    public static final class DuplicateProviderB extends AbstractComponentProvider<Runnable> implements FakeProvider {
        public DuplicateProviderB() {
            super("duplicate", OtherFakeComponent::new);
        }
    }

    private final ComponentRegistry<FakeProvider, Runnable> registry =
            ComponentRegistry.of(FakeProvider.class, FakeProvider::of, Runnable.class, "fake component");

    @Test
    public void resolvesRegisteredNameIgnoringCase() {
        assertEquals(FakeComponent.class, registry.create("one").getClass());
        assertEquals(FakeComponent.class, registry.create("ONE").getClass());
    }

    @Test
    public void resolvesUnregisteredClassName() {
        assertEquals(
                UnregisteredComponent.class,
                registry.create(UnregisteredComponent.class.getName()).getClass());
    }

    @Test
    @SuppressWarnings("deprecation")
    public void resolvesLegacyAlias() {
        ComponentRegistry<FakeProvider, Runnable> legacy = ComponentRegistry.of(
                FakeProvider.class,
                FakeProvider::of,
                Runnable.class,
                "fake component",
                type -> "legacy".equalsIgnoreCase(type) ? UnregisteredComponent.class.getName() : null);
        assertEquals(UnregisteredComponent.class, legacy.create("Legacy").getClass());
        // Registered names take precedence over legacy aliases
        assertEquals(FakeComponent.class, legacy.create("one").getClass());
    }

    @Test
    public void supportsProvidersThatDoNotExtendComponentProvider() {
        ComponentRegistry<FakeProvider, Runnable> adapted = ComponentRegistry.of(
                FakeProvider.class,
                provider -> "adapted-" + provider.getName(),
                FakeProvider::create,
                FakeProvider::of,
                Runnable.class,
                "fake component");
        assertEquals(FakeComponent.class, adapted.create("adapted-one").getClass());
        assertEquals(
                UnregisteredComponent.class,
                adapted.create(UnregisteredComponent.class.getName()).getClass());
    }

    @Test
    public void createReturnsDistinctInstances() {
        Runnable first = registry.create("one");
        Runnable second = registry.create("one");
        assertTrue(first instanceof FakeComponent);
        assertTrue(first != second);
    }

    @Test
    public void returnsRegisteredProvider() {
        FakeProvider provider = registry.getProvider("ONE");
        assertTrue(provider instanceof FakeProviderOne);
        assertEquals("One", provider.getName());
    }

    @Test
    public void returnsReflectiveProviderForUnregisteredClassName() {
        FakeProvider provider = registry.getProvider(UnregisteredComponent.class.getName());
        assertEquals(UnregisteredComponent.class.getName(), provider.getName());
        assertTrue(provider.create() instanceof UnregisteredComponent);
    }

    @Test
    public void wrapsProviderFailures() {
        ComponentRegistry<FakeProvider, Runnable> failing = ComponentRegistry.of(
                FakeProvider.class,
                FakeProvider::getName,
                provider -> {
                    throw new IllegalStateException("broken");
                },
                FakeProvider::of,
                Runnable.class,
                "fake component");
        FlumeException e = assertThrows(FlumeException.class, () -> failing.create("one"));
        assertTrue(e.getCause() instanceof IllegalStateException);
    }

    @Test
    public void rejectsUnknownType() {
        FlumeException e = assertThrows(
                FlumeException.class, () -> registry.create("unknown").getClass());
        assertTrue(e.getMessage(), e.getMessage().contains("[duplicate, one]"));
    }

    @Test
    public void rejectsClassOfWrongKind() {
        FlumeException e = assertThrows(FlumeException.class, () -> registry.create(Callable.class.getName())
                .getClass());
        assertTrue(e.getMessage(), e.getMessage().contains(Runnable.class.getName()));
    }

    @Test
    public void rejectsAmbiguousName() {
        FlumeException e = assertThrows(
                FlumeException.class, () -> registry.create("duplicate").getClass());
        assertTrue(e.getMessage(), e.getMessage().contains(DuplicateProviderA.class.getName()));
        assertTrue(e.getMessage(), e.getMessage().contains(DuplicateProviderB.class.getName()));
    }
}
