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
import com.google.common.base.Throwables;
import java.security.InvalidKeyException;
import java.security.Key;
import java.security.NoSuchAlgorithmException;
import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import org.apache.flume.channel.file.encryption.spi.CipherProviderService;
import org.apache.flume.spi.AbstractComponentProvider;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Decrypts the data files written with AES in Counter Mode by earlier versions of the file channel.
 *
 * <p>This provider cannot encrypt: new data files are written with {@link AESGCMNoPaddingProvider}.</p>
 */
public class AESCTRNoPaddingProvider extends CipherProvider {
    private static final Logger logger = LogManager.getLogger();
    static final String TYPE = "AES/CTR/NoPadding";

    static final String ENCRYPTION_UNSUPPORTED =
            "AESCTRNOPADDING can only read existing data files: use AESGCMNOPADDING to write new ones";

    /**
     * Returns {@code false}: this provider can only decrypt existing data files.
     */
    @Override
    public boolean canEncrypt() {
        return false;
    }

    /**
     * @throws UnsupportedOperationException always, since this provider cannot encrypt
     */
    @Override
    public Encryptor.Builder<? extends Encryptor> newEncryptorBuilder() {
        throw new UnsupportedOperationException(ENCRYPTION_UNSUPPORTED);
    }

    @Override
    public Decryptor.Builder<? extends Decryptor> newDecryptorBuilder() {
        return new DecryptorBuilder();
    }

    /**
     * Provides the {@code aesctrnopadding} cipher provider type.
     */
    @ServiceProvider(value = CipherProviderService.class, resolution = Resolution.OPTIONAL)
    public static final class Provider extends AbstractComponentProvider<CipherProvider>
            implements CipherProviderService {

        public Provider() {
            super("aesctrnopadding", AESCTRNoPaddingProvider::new);
        }
    }

    public static class DecryptorBuilder extends CipherProvider.Decryptor.Builder<AESCTRNoPaddingDecryptor> {
        @Override
        public AESCTRNoPaddingDecryptor build() {
            return new AESCTRNoPaddingDecryptor(key, parameters);
        }
    }

    private static class AESCTRNoPaddingDecryptor extends Decryptor {
        private Cipher cipher;

        private AESCTRNoPaddingDecryptor(Key key, byte[] parameters) {
            cipher = getCipher(key, Cipher.DECRYPT_MODE, parameters);
        }

        @Override
        public byte[] decrypt(byte[] cipherText) {
            return doFinal(cipher, cipherText);
        }

        @Override
        public String getCodec() {
            return TYPE;
        }
    }

    private static byte[] doFinal(Cipher cipher, byte[] input) throws DecryptionFailureException {
        try {
            return cipher.doFinal(input);
        } catch (Exception e) {
            String msg = "Unable to encrypt or decrypt data " + TYPE + " input.length " + input.length;
            logger.error(msg, e);
            throw new DecryptionFailureException(msg, e);
        }
    }

    private static Cipher getCipher(Key key, int mode, byte[] parameters) {
        try {
            Cipher cipher = Cipher.getInstance(TYPE);
            cipher.init(mode, key, new IvParameterSpec(parameters));
            return cipher;
        } catch (Exception e) {
            String msg = "Unable to load key using transformation: " + TYPE;
            if (e instanceof InvalidKeyException) {
                try {
                    int maxAllowedLen = Cipher.getMaxAllowedKeyLength(TYPE);
                    if (maxAllowedLen < 256) {
                        msg += "; Warning: Maximum allowed key length = " + maxAllowedLen
                                + " with the available JCE security policy files. Have you"
                                + " installed the JCE unlimited strength jurisdiction policy"
                                + " files?";
                    }
                } catch (NoSuchAlgorithmException ex) {
                    msg += "; Unable to find specified algorithm?";
                }
            }
            logger.error(msg, e);
            throw Throwables.propagate(e);
        }
    }
}
