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
package org.apache.flume.channel.file.encryption;

import aQute.bnd.annotation.Cardinality;
import aQute.bnd.annotation.Resolution;
import aQute.bnd.annotation.spi.ServiceConsumer;
import com.google.common.base.Preconditions;
import org.apache.flume.Context;
import org.apache.flume.channel.file.encryption.spi.KeyProviderService;
import org.apache.flume.spi.internal.ComponentRegistry;

/**
 * Creates the key providers of the file channel.
 *
 * <p>A key provider type is either the name of a registered {@link KeyProviderService}, compared
 * case-insensitively, or the fully qualified name of a {@link KeyProvider.Builder} class.</p>
 */
@ServiceConsumer(value = KeyProviderService.class, resolution = Resolution.OPTIONAL, cardinality = Cardinality.MULTIPLE)
public class KeyProviderFactory {

    private static final ComponentRegistry<KeyProviderService, KeyProvider.Builder> REGISTRY = ComponentRegistry.of(
            KeyProviderService.class, KeyProviderService::of, KeyProvider.Builder.class, "key provider");

    public static KeyProvider getInstance(String keyProviderType, Context context) {
        Preconditions.checkNotNull(keyProviderType, "key provider type must not be null");
        return REGISTRY.create(keyProviderType).build(context);
    }
}
