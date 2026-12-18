package io.github.khopland.varde.crypto;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * Low-level binary AES-256-GCM envelope encoder/decoder and per-subject HMAC-SHA256
 * identifier tokenizer.
 *
 * <p>Envelope v2 format (zero plaintext PII in header):
 * {@code version (1B=2) || keyVersion (4B) || subjectHashLen (4B) || subjectHash || iv (12B) || ciphertext+tag}.
 * GCM AAD binds the entire unencrypted header plus length-prefixed {@code topic} and {@code tokenizedIdentifier}.
 */
final class EnvelopeCrypto {

    private static final byte VERSION_2 = 2;
    private static final int IV_LENGTH = 12;
    private static final int GCM_TAG_BITS = 128;
    /** One per thread: a shared instance serializes every push on its monitor. */
    private static final ThreadLocal<SecureRandom> RNG = ThreadLocal.withInitial(SecureRandom::new);

    private EnvelopeCrypto() {}

    static String tokenizeIdentifier(byte[] tokenKey, String rawIdentifier) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(tokenKey, "HmacSHA256"));
            byte[] digest = mac.doFinal(rawIdentifier.getBytes(StandardCharsets.UTF_8));
            return "tok:" + Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
        } catch (GeneralSecurityException e) {
            throw new VardeException("Failed to tokenize identifier", e);
        }
    }

    static byte[] seal(
        KeyProvider.SubjectKey subjectKey,
        String subjectId,
        String topic,
        String tokenizedIdentifier,
        String rawIdentifier,
        Map<String, String> sensitiveHeaders,
        byte @Nullable [] payloadBytes
    ) {
        byte[] subjectHashBytes = subjectKey.subjectHash().getBytes(StandardCharsets.UTF_8);
        byte[] header = buildHeader(subjectKey.keyVersion(), subjectHashBytes);
        byte[] iv = new byte[IV_LENGTH];
        RNG.get().nextBytes(iv);
        byte[] aad = buildAad(header, topic, tokenizedIdentifier);

        byte[] ciphertext;
        byte[] plaintext = encodeInner(subjectId, rawIdentifier, sensitiveHeaders, payloadBytes);
        byte[] aesKey = subjectKey.aesKey();
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(aesKey, "AES"), new GCMParameterSpec(GCM_TAG_BITS, iv));
            cipher.updateAAD(aad);
            ciphertext = cipher.doFinal(plaintext);
        } catch (GeneralSecurityException e) {
            throw new VardeException("Failed to encrypt Varde envelope", e);
        } finally {
            Arrays.fill(plaintext, (byte) 0);
            Arrays.fill(aesKey, (byte) 0);
        }

        ByteBuffer out = ByteBuffer.allocate(header.length + IV_LENGTH + ciphertext.length);
        out.put(header);
        out.put(iv);
        out.put(ciphertext);
        return out.array();
    }

    static final class EnvelopeFormatException extends VardeException {
        EnvelopeFormatException(String message) {
            super(message);
        }

        EnvelopeFormatException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    static DecryptedInner open(
        KeyProvider keyProvider,
        String topic,
        String tokenizedIdentifier,
        byte[] envelope
    ) {
        ByteBuffer in = ByteBuffer.wrap(envelope);
        if (in.remaining() < 1 + 4 + 4 + IV_LENGTH) {
            throw new EnvelopeFormatException("Truncated encrypted envelope");
        }
        byte version = in.get();
        if (version != VERSION_2) {
            throw new EnvelopeFormatException("Unsupported envelope version: " + version);
        }
        int keyVersion = in.getInt();
        if (keyVersion < 1) {
            throw new EnvelopeFormatException("Invalid key version in envelope");
        }
        int hashLen = in.getInt();
        if (hashLen <= 0 || hashLen > in.remaining() - IV_LENGTH) {
            throw new EnvelopeFormatException("Corrupt subject hash length in envelope");
        }
        byte[] hashBytes = new byte[hashLen];
        in.get(hashBytes);
        String subjectHash = new String(hashBytes, StandardCharsets.UTF_8);

        int headerLen = 1 + 4 + 4 + hashLen;
        byte[] header = new byte[headerLen];
        System.arraycopy(envelope, 0, header, 0, headerLen);

        byte[] iv = new byte[IV_LENGTH];
        in.get(iv);
        byte[] ciphertext = new byte[in.remaining()];
        in.get(ciphertext);

        byte[] aesKey = keyProvider.keyForHash(subjectHash, keyVersion);
        byte[] aad = buildAad(header, topic, tokenizedIdentifier);
        byte[] plaintext;
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(aesKey, "AES"), new GCMParameterSpec(GCM_TAG_BITS, iv));
            cipher.updateAAD(aad);
            plaintext = cipher.doFinal(ciphertext);
        } catch (GeneralSecurityException e) {
            throw new EnvelopeFormatException("Failed to decrypt or authenticate Varde envelope", e);
        }

        try {
            return decodeInner(plaintext);
        } catch (BufferUnderflowException e) {
            throw new EnvelopeFormatException("Truncated decrypted envelope payload", e);
        } finally {
            // decodeInner copied everything it returns
            Arrays.fill(plaintext, (byte) 0);
        }
    }

    private static byte[] buildHeader(int keyVersion, byte[] subjectHashBytes) {
        ByteBuffer hdr = ByteBuffer.allocate(1 + 4 + 4 + subjectHashBytes.length);
        hdr.put(VERSION_2);
        hdr.putInt(keyVersion);
        hdr.putInt(subjectHashBytes.length);
        hdr.put(subjectHashBytes);
        return hdr.array();
    }

    private static byte[] buildAad(byte[] header, String topic, String tokenizedIdentifier) {
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
        byte[] tokBytes = tokenizedIdentifier.getBytes(StandardCharsets.UTF_8);
        ByteBuffer aad = ByteBuffer.allocate(header.length + 4 + topicBytes.length + 4 + tokBytes.length);
        aad.put(header);
        aad.putInt(topicBytes.length).put(topicBytes);
        aad.putInt(tokBytes.length).put(tokBytes);
        return aad.array();
    }

    private static byte[] encodeInner(
        String subjectId,
        String rawIdentifier,
        Map<String, String> headers,
        byte @Nullable [] payload
    ) {
        byte[] subjBytes = subjectId.getBytes(StandardCharsets.UTF_8);
        byte[] rawIdBytes = rawIdentifier.getBytes(StandardCharsets.UTF_8);
        int size = 4 + subjBytes.length + 4 + rawIdBytes.length + 4 + 4 + (payload != null ? payload.length : 0);
        for (Map.Entry<String, String> e : headers.entrySet()) {
            size += 4 + e.getKey().getBytes(StandardCharsets.UTF_8).length;
            size += 4 + e.getValue().getBytes(StandardCharsets.UTF_8).length;
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.putInt(subjBytes.length).put(subjBytes);
        buf.putInt(rawIdBytes.length).put(rawIdBytes);
        buf.putInt(headers.size());
        for (Map.Entry<String, String> e : headers.entrySet()) {
            byte[] kb = e.getKey().getBytes(StandardCharsets.UTF_8);
            byte[] vb = e.getValue().getBytes(StandardCharsets.UTF_8);
            buf.putInt(kb.length).put(kb);
            buf.putInt(vb.length).put(vb);
        }
        if (payload == null) {
            buf.putInt(-1);
        } else {
            buf.putInt(payload.length).put(payload);
        }
        return buf.array();
    }

    private static DecryptedInner decodeInner(byte[] plaintext) {
        ByteBuffer buf = ByteBuffer.wrap(plaintext);
        String subjectId = readString(buf);
        String rawId = readString(buf);

        int hdrCount = buf.getInt();
        if (hdrCount < 0) {
            throw new EnvelopeFormatException("Corrupt header count in decrypted envelope");
        }
        Map<String, String> headers = hdrCount == 0 ? Map.of() : new LinkedHashMap<>(hdrCount);
        for (int i = 0; i < hdrCount; i++) {
            String k = readString(buf);
            String v = readString(buf);
            headers.put(k, v);
        }

        int payloadLen = buf.getInt();
        byte[] payload = null;
        if (payloadLen >= 0) {
            if (payloadLen > buf.remaining()) {
                throw new EnvelopeFormatException("Corrupt payload length in decrypted envelope");
            }
            payload = new byte[payloadLen];
            buf.get(payload);
        }
        return new DecryptedInner(subjectId, rawId, Collections.unmodifiableMap(headers), payload);
    }

    private static String readString(ByteBuffer buf) {
        int len = buf.getInt();
        if (len < 0 || len > buf.remaining()) {
            throw new EnvelopeFormatException("Corrupt string length in decrypted envelope");
        }
        byte[] bytes = new byte[len];
        buf.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    @SuppressWarnings("ArrayRecordComponent")
    record DecryptedInner(
        String subjectId,
        String rawIdentifier,
        Map<String, String> sensitiveHeaders,
        byte @Nullable [] payload
    ) {}
}
