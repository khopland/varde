# Encryption (`varde-crypto`)

`varde-crypto` keeps personal data out of Postgres. On an encrypted topic:

- The payload, identifier, subject id and sensitive headers are stored in an AES-256-GCM envelope.
- The stored identifier is an HMAC token that differs per subject. It still works for ordering and deduplication.
- Error messages are scrubbed before they are stored.
- `shred(subjectId)` on the key store destroys a subject's key, which makes all their tasks unreadable. Handlers then
  cancel or dead-letter them.

## Setup

With the starter, setting the keys is enough:

```yaml
varde:
  crypto:
    keks:                                       # base64, 32 bytes each; wrap the per-subject keys in Postgres
      kek-2026: ${VARDE_KEK_2026}
    subject-hash-key: ${VARDE_SUBJECT_HASH_KEY} # base64, at least 32 bytes; hashes subject ids
```

With more than one KEK, set `varde.crypto.active-kek-id` too. Define a `KeyWrapper` bean to keep KEKs in a KMS or Vault,
or a `KeyProvider` or `VardeCrypto` bean to replace the rest.

## Use

Encryption is opt-in per topic. Implement `EncryptedTopicHandler<T>` or `EncryptedBatchTopicHandler<T>`:

```java
@Component
public class NoticesHandler implements EncryptedTopicHandler<Notice> {
    @Override
    public Decision handle(VardeCrypto.DecryptedTask<Notice> task) {
        mailer.send(task.sensitiveHeaders().get("email"), task.payload());
        return Decision.success();
    }
}

crypto.push(varde, NoticesHandler.class, subjectId, rawIdentifier, notice, Map.of("email", email));
```

To the rest of Varde the topic carries `byte[]`, so `varde.push(NoticesHandler.class, id, notice)` does not compile and
plaintext only gets in through `VardeCrypto`. Without Spring, register the handler with
`builder.internalTopic(crypto.wrap(new NoticesHandler()))`. In a batch handler, `VardeCrypto.decrypted(task)` gives you
the subject, raw identifier and sensitive headers.

## What is written back

- Retry and dead-letter errors become a scrubbed `RedactedException`. Filter reasons, suspend reasons and success details
  become `Redacted`.
- Commit hooks write what you tell them to, so personal data in your own tables is yours to protect.
- A missing, malformed or tampered envelope dead-letters the task.
- A task that a batch handler returns no decision for is retried. On plaintext topics it counts as a success.
- If the key provider fails, for example in a database or KMS outage, the task retries and resumes when keys are back.
