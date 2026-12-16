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

import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.SecureRandom;
import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import org.apache.flume.FlumeException;

/**
 * Writes data files in the format of the {@code AESCTRNOPADDING} provider of earlier versions, so that tests can
 * check that such files remain readable.
 */
public class LegacyAESCTRNoPaddingProvider extends CipherProvider {

    @Override
    public Encryptor.Builder<? extends Encryptor> newEncryptorBuilder() {
        return new Encryptor.Builder<Encryptor>() {
            @Override
            public Encryptor build() {
                byte[] seed = new byte[12];
                new SecureRandom().nextBytes(seed);
                return new LegacyEncryptor(
                        key, ByteBuffer.allocate(16).put(seed).putInt(1).array());
            }
        };
    }

    @Override
    public Decryptor.Builder<? extends Decryptor> newDecryptorBuilder() {
        return new AESCTRNoPaddingProvider().newDecryptorBuilder();
    }

    private static final class LegacyEncryptor extends Encryptor {
        private final byte[] parameters;
        private final Cipher cipher;

        private LegacyEncryptor(Key key, byte[] parameters) {
            this.parameters = parameters;
            try {
                cipher = Cipher.getInstance(AESCTRNoPaddingProvider.TYPE);
                cipher.init(Cipher.ENCRYPT_MODE, key, new IvParameterSpec(parameters));
            } catch (GeneralSecurityException e) {
                throw new FlumeException(e);
            }
        }

        @Override
        public byte[] encrypt(byte[] clearText) {
            try {
                return cipher.doFinal(clearText);
            } catch (GeneralSecurityException e) {
                throw new FlumeException(e);
            }
        }

        @Override
        public byte[] getParameters() {
            return parameters;
        }

        @Override
        public String getCodec() {
            return AESCTRNoPaddingProvider.TYPE;
        }
    }
}
