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

import aQute.bnd.annotation.Resolution;
import aQute.bnd.annotation.spi.ServiceProvider;
import com.google.common.base.Preconditions;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.SecureRandom;
import java.util.Arrays;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import org.apache.flume.FlumeException;
import org.apache.flume.channel.file.encryption.spi.CipherProviderService;
import org.apache.flume.spi.AbstractComponentProvider;

/**
 * Encrypts each record of a data file with AES in Galois/Counter Mode.
 *
 * <p>Each encrypted record consists of a 4-byte record counter, followed by the ciphertext and the 16-byte
 * authentication tag. The 12-byte nonce of a record consists of an 8-byte prefix, chosen at random for each
 * data file and stored as the parameters of the file, followed by the record counter.</p>
 */
public class AESGCMNoPaddingProvider extends CipherProvider {
    static final String TYPE = "AES/GCM/NoPadding";

    static final int PREFIX_LENGTH = 8;
    static final int COUNTER_LENGTH = 4;
    static final int NONCE_LENGTH = PREFIX_LENGTH + COUNTER_LENGTH;
    static final int TAG_LENGTH = 16;

    private static final long MAX_RECORDS = 1L << 32;

    @Override
    public Encryptor.Builder<? extends Encryptor> newEncryptorBuilder() {
        return new EncryptorBuilder();
    }

    @Override
    public Decryptor.Builder<? extends Decryptor> newDecryptorBuilder() {
        return new DecryptorBuilder();
    }

    /**
     * Provides the {@code aesgcmnopadding} cipher provider type.
     */
    @ServiceProvider(value = CipherProviderService.class, resolution = Resolution.OPTIONAL)
    public static final class Provider extends AbstractComponentProvider<CipherProvider>
            implements CipherProviderService {

        public Provider() {
            super("aesgcmnopadding", AESGCMNoPaddingProvider::new);
        }
    }

    private static class EncryptorBuilder extends CipherProvider.Encryptor.Builder<AESGCMNoPaddingEncryptor> {
        @Override
        public AESGCMNoPaddingEncryptor build() {
            byte[] prefix = new byte[PREFIX_LENGTH];
            new SecureRandom().nextBytes(prefix);
            return new AESGCMNoPaddingEncryptor(key, prefix);
        }
    }

    private static class DecryptorBuilder extends CipherProvider.Decryptor.Builder<AESGCMNoPaddingDecryptor> {
        @Override
        public AESGCMNoPaddingDecryptor build() {
            Preconditions.checkArgument(
                    parameters != null && parameters.length == PREFIX_LENGTH,
                    "Invalid parameters for " + TYPE + " data file");
            return new AESGCMNoPaddingDecryptor(key, parameters);
        }
    }

    private static class AESGCMNoPaddingEncryptor extends Encryptor {
        private final Key key;
        private final byte[] prefix;
        private final Cipher cipher;
        private long counter;

        private AESGCMNoPaddingEncryptor(Key key, byte[] prefix) {
            this.key = Preconditions.checkNotNull(key, "key cannot be null");
            this.prefix = prefix;
            this.cipher = getCipher();
        }

        @Override
        public byte[] getParameters() {
            return prefix.clone();
        }

        @Override
        public String getCodec() {
            return TYPE;
        }

        @Override
        public synchronized byte[] encrypt(byte[] clearText) {
            Preconditions.checkNotNull(clearText, "clearText cannot be null");
            if (counter >= MAX_RECORDS) {
                throw new FlumeException("Too many records encrypted with " + TYPE + " in one data file");
            }
            byte[] nonce = ByteBuffer.allocate(NONCE_LENGTH)
                    .put(prefix)
                    .putInt((int) counter++)
                    .array();
            try {
                cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(TAG_LENGTH * 8, nonce));
                byte[] cipherText = new byte[COUNTER_LENGTH + cipher.getOutputSize(clearText.length)];
                // Only the counter is stored: the prefix is in the parameters of the data file
                System.arraycopy(nonce, PREFIX_LENGTH, cipherText, 0, COUNTER_LENGTH);
                int length = cipher.doFinal(clearText, 0, clearText.length, cipherText, COUNTER_LENGTH);
                return length == cipherText.length - COUNTER_LENGTH
                        ? cipherText
                        : Arrays.copyOf(cipherText, COUNTER_LENGTH + length);
            } catch (GeneralSecurityException e) {
                throw new FlumeException("Unable to encrypt data with " + TYPE, e);
            }
        }
    }

    private static class AESGCMNoPaddingDecryptor extends Decryptor {
        private final Key key;
        private final byte[] prefix;
        private final Cipher cipher;

        private AESGCMNoPaddingDecryptor(Key key, byte[] prefix) {
            this.key = Preconditions.checkNotNull(key, "key cannot be null");
            this.prefix = prefix.clone();
            this.cipher = getCipher();
        }

        @Override
        public byte[] decrypt(byte[] cipherText) {
            Preconditions.checkNotNull(cipherText, "cipherText cannot be null");
            if (cipherText.length < COUNTER_LENGTH + TAG_LENGTH) {
                throw new DecryptionFailureException(
                        "Unable to decrypt data with " + TYPE + ": input.length " + cipherText.length);
            }
            // A record of another data file gets the wrong nonce and fails the tag verification
            byte[] nonce = ByteBuffer.allocate(NONCE_LENGTH)
                    .put(prefix)
                    .put(cipherText, 0, COUNTER_LENGTH)
                    .array();
            try {
                cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(TAG_LENGTH * 8, nonce));
                return cipher.doFinal(cipherText, COUNTER_LENGTH, cipherText.length - COUNTER_LENGTH);
            } catch (GeneralSecurityException e) {
                throw new DecryptionFailureException(
                        "Unable to decrypt data with " + TYPE + ": input.length " + cipherText.length, e);
            }
        }

        @Override
        public String getCodec() {
            return TYPE;
        }
    }

    private static Cipher getCipher() {
        try {
            return Cipher.getInstance(TYPE);
        } catch (GeneralSecurityException e) {
            throw new FlumeException("Unable to load cipher " + TYPE, e);
        }
    }
}
