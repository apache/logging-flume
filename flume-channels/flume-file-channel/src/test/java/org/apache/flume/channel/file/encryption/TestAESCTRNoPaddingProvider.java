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
import java.nio.charset.StandardCharsets;
import java.security.Key;
import java.security.SecureRandom;
import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.spec.IvParameterSpec;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class TestAESCTRNoPaddingProvider {
    private Key key;
    private byte[] parameters;
    private Cipher legacyCipher;

    @Before
    public void setup() throws Exception {
        KeyGenerator keyGen = KeyGenerator.getInstance("AES");
        key = keyGen.generateKey();
        // Parameters and records as written by earlier versions of the file channel
        byte[] seed = new byte[12];
        new SecureRandom().nextBytes(seed);
        parameters = ByteBuffer.allocate(16).put(seed).putInt(1).array();
        legacyCipher = Cipher.getInstance(AESCTRNoPaddingProvider.TYPE);
        legacyCipher.init(Cipher.ENCRYPT_MODE, key, new IvParameterSpec(parameters));
    }

    private byte[] legacyEncrypt(String clearText) throws Exception {
        return legacyCipher.doFinal(clearText.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    public void testDecryptsExistingRecords() throws Exception {
        String[] records = {"mn state fair is the place to be", "", "another record"};
        byte[][] cipherTexts = new byte[records.length][];
        for (int i = 0; i < records.length; i++) {
            cipherTexts[i] = legacyEncrypt(records[i]);
        }
        CipherProvider.Decryptor decryptor = CipherProviderFactory.getDecrypter("AESCTRNOPADDING", key, parameters);
        // Records are read in any order
        for (int i = records.length - 1; i >= 0; i--) {
            Assert.assertEquals(records[i], new String(decryptor.decrypt(cipherTexts[i]), StandardCharsets.UTF_8));
        }
    }

    @Test(expected = NullPointerException.class)
    public void testNullCipherText() {
        CipherProviderFactory.getDecrypter("AESCTRNOPADDING", key, parameters).decrypt(null);
    }

    @Test
    public void testCannotEncrypt() {
        try {
            CipherProviderFactory.getEncrypter("AESCTRNOPADDING", key);
            Assert.fail("Expected UnsupportedOperationException");
        } catch (UnsupportedOperationException e) {
            Assert.assertEquals(AESCTRNoPaddingProvider.ENCRYPTION_UNSUPPORTED, e.getMessage());
        }
    }

    @Test
    public void testCanEncrypt() {
        Assert.assertFalse(CipherProviderFactory.getProvider("AESCTRNOPADDING").canEncrypt());
        Assert.assertTrue(CipherProviderFactory.getProvider("AESGCMNOPADDING").canEncrypt());
    }
}
