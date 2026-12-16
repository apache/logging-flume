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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.security.Key;
import javax.crypto.KeyGenerator;
import org.apache.flume.Context;
import org.apache.flume.FlumeException;
import org.junit.Test;

public class TestEncryptionProviderTypes {

    private static final Key KEY = newKey();

    private static Key newKey() {
        try {
            KeyGenerator generator = KeyGenerator.getInstance("AES");
            generator.init(128);
            return generator.generateKey();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    public void testCipherProviderTypes() {
        byte[] plainText = {1, 2, 3, 4};
        for (String type :
                new String[] {"AESCTRNOPADDING", "aesctrnopadding", AESCTRNoPaddingProvider.class.getName()}) {
            assertTrue(type, CipherProviderFactory.getProvider(type) instanceof AESCTRNoPaddingProvider);
        }
        for (String type :
                new String[] {"AESGCMNOPADDING", "aesgcmnopadding", AESGCMNoPaddingProvider.class.getName()}) {
            CipherProvider.Encryptor encryptor = CipherProviderFactory.getEncrypter(type, KEY);
            CipherProvider.Decryptor decryptor =
                    CipherProviderFactory.getDecrypter(type, KEY, encryptor.getParameters());
            assertEquals(AESGCMNoPaddingProvider.TYPE, encryptor.getCodec());
            assertArrayEquals(type, plainText, decryptor.decrypt(encryptor.encrypt(plainText)));
        }
    }

    @Test
    public void testUnknownCipherProviderType() {
        FlumeException e = assertThrows(FlumeException.class, () -> CipherProviderFactory.getEncrypter("invalid", KEY));
        assertTrue(e.getMessage(), e.getMessage().contains("aesctrnopadding"));
    }

    @Test
    public void testKeyProviderTypes() {
        for (String type : new String[] {"JCEKSFILE", "jceksfile", JCEFileKeyProvider.Builder.class.getName()}) {
            // An empty context reaches the builder of the JCE key provider, which rejects it
            IllegalStateException e = assertThrows(
                    type, IllegalStateException.class, () -> KeyProviderFactory.getInstance(type, new Context()));
            assertEquals("KeyStore file not specified", e.getMessage());
        }
    }

    @Test
    public void testUnknownKeyProviderType() {
        FlumeException e =
                assertThrows(FlumeException.class, () -> KeyProviderFactory.getInstance("invalid", new Context()));
        assertTrue(e.getMessage(), e.getMessage().contains("jceksfile"));
    }
}
