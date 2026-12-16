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
import java.security.Key;
import org.apache.flume.channel.file.encryption.spi.CipherProviderService;
import org.apache.flume.spi.internal.ComponentRegistry;

/**
 * Creates the encryptors and decryptors of the file channel.
 *
 * <p>A cipher provider type is either the name of a registered {@link CipherProviderService}, compared
 * case-insensitively, or the fully qualified name of a {@link CipherProvider} class.</p>
 */
@ServiceConsumer(
        value = CipherProviderService.class,
        resolution = Resolution.OPTIONAL,
        cardinality = Cardinality.MULTIPLE)
public class CipherProviderFactory {

    private static final ComponentRegistry<CipherProviderService, CipherProvider> REGISTRY = ComponentRegistry.of(
            CipherProviderService.class, CipherProviderService::of, CipherProvider.class, "cipher provider");

    public static CipherProvider.Encryptor getEncrypter(String cipherProviderType, Key key) {
        if (cipherProviderType == null) {
            return null;
        }
        CipherProvider provider = getProvider(cipherProviderType);
        return provider.newEncryptorBuilder().setKey(key).build();
    }

    public static CipherProvider.Decryptor getDecrypter(String cipherProviderType, Key key, byte[] parameters) {
        if (cipherProviderType == null) {
            return null;
        }
        CipherProvider provider = getProvider(cipherProviderType);
        return provider.newDecryptorBuilder()
                .setKey(key)
                .setParameters(parameters)
                .build();
    }

    /**
     * Creates the cipher provider selected by a type.
     *
     * @param cipherProviderType the name of a registered cipher provider, or the fully qualified name of a
     *                           {@link CipherProvider} class.
     * @throws org.apache.flume.FlumeException if the type is unknown or the provider cannot be created.
     */
    public static CipherProvider getProvider(String cipherProviderType) {
        Preconditions.checkNotNull(cipherProviderType, "cipher provider type must not be null");
        return REGISTRY.create(cipherProviderType);
    }
}
