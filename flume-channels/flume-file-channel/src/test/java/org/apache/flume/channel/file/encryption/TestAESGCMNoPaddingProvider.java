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
import java.util.Arrays;
import javax.crypto.KeyGenerator;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class TestAESGCMNoPaddingProvider {
    private static final String TYPE = "AESGCMNOPADDING";

    private Key key;
    private CipherProvider.Encryptor encryptor;
    private CipherProvider.Decryptor decryptor;

    @Before
    public void setup() throws Exception {
        KeyGenerator keyGen = KeyGenerator.getInstance("AES");
        key = keyGen.generateKey();
        encryptor = CipherProviderFactory.getEncrypter(TYPE, key);
        decryptor = CipherProviderFactory.getDecrypter(TYPE, key, encryptor.getParameters());
    }

    @Test
    public void testSuite() throws Exception {
        new CipherProviderTestSuite(encryptor, decryptor).test();
    }

    @Test
    public void testRecordLayout() {
        byte[] clearText = "mn state fair is the place to be".getBytes(StandardCharsets.UTF_8);
        byte[] cipherText = encryptor.encrypt(clearText);
        Assert.assertEquals(AESGCMNoPaddingProvider.PREFIX_LENGTH, encryptor.getParameters().length);
        Assert.assertEquals(
                AESGCMNoPaddingProvider.COUNTER_LENGTH + clearText.length + AESGCMNoPaddingProvider.TAG_LENGTH,
                cipherText.length);
        // The records start with their counter
        Assert.assertEquals(0, ByteBuffer.wrap(cipherText).getInt());
        Assert.assertEquals(1, ByteBuffer.wrap(encryptor.encrypt(clearText)).getInt());
    }

    @Test
    public void testEqualRecordsHaveDifferentCipherTexts() {
        byte[] clearText = "mn state fair is the place to be".getBytes(StandardCharsets.UTF_8);
        byte[] first = encryptor.encrypt(clearText);
        byte[] second = encryptor.encrypt(clearText);
        Assert.assertFalse(Arrays.equals(first, second));
        byte[] firstBody = Arrays.copyOfRange(first, AESGCMNoPaddingProvider.COUNTER_LENGTH, first.length);
        byte[] secondBody = Arrays.copyOfRange(second, AESGCMNoPaddingProvider.COUNTER_LENGTH, second.length);
        Assert.assertFalse(Arrays.equals(firstBody, secondBody));
        Assert.assertArrayEquals(clearText, decryptor.decrypt(second));
        Assert.assertArrayEquals(clearText, decryptor.decrypt(first));
    }

    @Test
    public void testRecordsAreReadInAnyOrder() {
        String[] records = {"first", "", "third record"};
        byte[][] cipherTexts = new byte[records.length][];
        for (int i = 0; i < records.length; i++) {
            cipherTexts[i] = encryptor.encrypt(records[i].getBytes(StandardCharsets.UTF_8));
        }
        for (int i = records.length - 1; i >= 0; i--) {
            Assert.assertEquals(records[i], new String(decryptor.decrypt(cipherTexts[i]), StandardCharsets.UTF_8));
        }
    }

    @Test
    public void testModifiedRecordIsRejected() {
        byte[] cipherText = encryptor.encrypt("mn state fair is the place to be".getBytes(StandardCharsets.UTF_8));
        // The counter, the ciphertext and the tag
        for (int position : new int[] {0, AESGCMNoPaddingProvider.COUNTER_LENGTH, cipherText.length - 1}) {
            byte[] modified = cipherText.clone();
            modified[position] ^= 1;
            Assert.assertThrows(DecryptionFailureException.class, () -> decryptor.decrypt(modified));
        }
    }

    @Test
    public void testTruncatedRecordIsRejected() {
        byte[] cipherText = encryptor.encrypt(new byte[0]);
        Assert.assertThrows(
                DecryptionFailureException.class,
                () -> decryptor.decrypt(Arrays.copyOf(cipherText, cipherText.length - 1)));
    }

    @Test
    public void testRecordOfAnotherFileIsRejected() {
        // Same key and counter, but another nonce prefix
        CipherProvider.Encryptor other = CipherProviderFactory.getEncrypter(TYPE, key);
        byte[] cipherText = other.encrypt("mn state fair is the place to be".getBytes(StandardCharsets.UTF_8));
        Assert.assertThrows(DecryptionFailureException.class, () -> decryptor.decrypt(cipherText));
    }

    @Test
    public void testWrongKeyIsRejected() throws Exception {
        Key otherKey = KeyGenerator.getInstance("AES").generateKey();
        CipherProvider.Decryptor otherDecryptor =
                CipherProviderFactory.getDecrypter(TYPE, otherKey, encryptor.getParameters());
        byte[] cipherText = encryptor.encrypt("mn state fair is the place to be".getBytes(StandardCharsets.UTF_8));
        Assert.assertThrows(DecryptionFailureException.class, () -> otherDecryptor.decrypt(cipherText));
    }

    @Test
    public void testInvalidParameters() {
        Assert.assertThrows(
                IllegalArgumentException.class, () -> CipherProviderFactory.getDecrypter(TYPE, key, new byte[16]));
    }
}
