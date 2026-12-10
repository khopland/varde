package io.github.khopland.varde.crypto;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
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
 * Low-level binary AES-256-GCM envelope encoder/decoder and deterministic HMAC-SHA256
 * identifier tokenizer.
 */
final class EnvelopeCrypto {

    private static final byte VERSION_1 = 1;
    private static final int IV_LENGTH = 12;
    private static final int GCM_TAG_BITS = 128;
    private static final SecureRandom RNG = new SecureRandom();

    private EnvelopeCrypto() {}

    static String tokenizeIdentifier(byte[] hmacKey, String rawIdentifier) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(hmacKey, "HmacSHA256"));
            byte[] digest = mac.doFinal(rawIdentifier.getBytes(StandardCharsets.UTF_8));
            return "tok:" + Base64.getUrlEncoder().withoutPadding().encodeToString(digest);
        } catch (GeneralSecurityException e) {
            throw new VardeException("Failed to tokenize identifier", e);
        }
    }

    static byte[] seal(
        byte[] aesKey,
        String subjectId,
        String topic,
        String tokenizedIdentifier,
        String rawIdentifier,
        Map<String, String> sensitiveHeaders,
        byte @Nullable [] payloadBytes
    ) {
        byte[] subjectBytes = subjectId.getBytes(StandardCharsets.UTF_8);
        byte[] plaintext = encodeInner(rawIdentifier, sensitiveHeaders, payloadBytes);
        byte[] iv = new byte[IV_LENGTH];
        RNG.nextBytes(iv);
        byte[] aad = (topic + ":" + tokenizedIdentifier).getBytes(StandardCharsets.UTF_8);

        byte[] ciphertext;
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(aesKey, "AES"), new GCMParameterSpec(GCM_TAG_BITS, iv));
            cipher.updateAAD(aad);
            ciphertext = cipher.doFinal(plaintext);
        } catch (GeneralSecurityException e) {
            throw new VardeException("Failed to encrypt Varde envelope", e);
        }

        ByteBuffer out = ByteBuffer.allocate(1 + 4 + subjectBytes.length + IV_LENGTH + ciphertext.length);
        out.put(VERSION_1);
        out.putInt(subjectBytes.length);
        out.put(subjectBytes);
        out.put(iv);
        out.put(ciphertext);
        return out.array();
    }

    static DecryptedInner open(
        KeyProvider keyProvider,
        String topic,
        String tokenizedIdentifier,
        byte[] envelope
    ) {
        ByteBuffer in = ByteBuffer.wrap(envelope);
        if (in.remaining() < 1 + 4 + IV_LENGTH) {
            throw new VardeException("Truncated encrypted envelope");
        }
        byte version = in.get();
        if (version != VERSION_1) {
            throw new VardeException("Unsupported envelope version: " + version);
        }
        int subjectLen = in.getInt();
        if (subjectLen < 0 || subjectLen > in.remaining() - IV_LENGTH) {
            throw new VardeException("Corrupt subject length in envelope");
        }
        byte[] subjectBytes = new byte[subjectLen];
        in.get(subjectBytes);
        String subjectId = new String(subjectBytes, StandardCharsets.UTF_8);

        byte[] iv = new byte[IV_LENGTH];
        in.get(iv);
        byte[] ciphertext = new byte[in.remaining()];
        in.get(ciphertext);

        byte[] aesKey = keyProvider.existingKeyFor(subjectId);
        byte[] aad = (topic + ":" + tokenizedIdentifier).getBytes(StandardCharsets.UTF_8);
        byte[] plaintext;
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(aesKey, "AES"), new GCMParameterSpec(GCM_TAG_BITS, iv));
            cipher.updateAAD(aad);
            plaintext = cipher.doFinal(ciphertext);
        } catch (GeneralSecurityException e) {
            throw new VardeException("Failed to decrypt or authenticate Varde envelope", e);
        }

        return decodeInner(subjectId, plaintext);
    }

    private static byte[] encodeInner(String rawIdentifier, Map<String, String> headers, byte @Nullable [] payload) {
        byte[] rawIdBytes = rawIdentifier.getBytes(StandardCharsets.UTF_8);
        int size = 4 + rawIdBytes.length + 4 + 4 + (payload != null ? payload.length : 0);
        for (Map.Entry<String, String> e : headers.entrySet()) {
            size += 4 + e.getKey().getBytes(StandardCharsets.UTF_8).length;
            size += 4 + e.getValue().getBytes(StandardCharsets.UTF_8).length;
        }
        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.putInt(rawIdBytes.length);
        buf.put(rawIdBytes);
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

    private static DecryptedInner decodeInner(String subjectId, byte[] plaintext) {
        ByteBuffer buf = ByteBuffer.wrap(plaintext);
        int rawIdLen = buf.getInt();
        byte[] rawIdBytes = new byte[rawIdLen];
        buf.get(rawIdBytes);
        String rawId = new String(rawIdBytes, StandardCharsets.UTF_8);

        int hdrCount = buf.getInt();
        Map<String, String> headers = hdrCount == 0 ? Map.of() : new LinkedHashMap<>(hdrCount);
        for (int i = 0; i < hdrCount; i++) {
            int kLen = buf.getInt();
            byte[] kb = new byte[kLen];
            buf.get(kb);
            int vLen = buf.getInt();
            byte[] vb = new byte[vLen];
            buf.get(vb);
            headers.put(new String(kb, StandardCharsets.UTF_8), new String(vb, StandardCharsets.UTF_8));
        }

        int payloadLen = buf.getInt();
        byte[] payload = null;
        if (payloadLen >= 0) {
            payload = new byte[payloadLen];
            buf.get(payload);
        }
        return new DecryptedInner(subjectId, rawId, Collections.unmodifiableMap(headers), payload);
    }

    @SuppressWarnings("ArrayRecordComponent")
    record DecryptedInner(
        String subjectId,
        String rawIdentifier,
        Map<String, String> sensitiveHeaders,
        byte @Nullable [] payload
    ) {}
}
