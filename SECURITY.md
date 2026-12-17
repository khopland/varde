# Security Policy

## Supported Versions

Varde is pre-1.0. Security fixes go to `main` and to the next release; older releases are not patched.

## Reporting a Vulnerability

Please do not open a public issue for security problems. Report them privately through GitHub's
[private vulnerability reporting](https://github.com/khopland/varde/security/advisories/new) instead.

Include the affected module, the version or commit, steps to reproduce, and the impact you expect. You should get an
answer within a week. Once a fix is ready, the advisory is published together with it.

Reports are especially welcome for:

- `varde-crypto`: key handling, envelope encryption, identifier tokenization, crypto-shredding, and PII leaking
  into errors or logs.
- `varde-ui`: authentication, CSRF, Host/Origin checks, and anything that lets a request read or change tasks it
  should not.
- SQL injection or schema escape through topic names, identifiers, selectors, or the `schema` setting.
