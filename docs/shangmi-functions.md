# ShangMi SQL Functions

wodenbase extends SQL with SM2 public-key encryption and signatures, SM3
digests, and SM4 symmetric encryption. The implementation uses the bundled
OpenSSL 3.5 LTS through safe Rust interfaces. No external provider or system
OpenSSL installation is required. These functions are also available in builds
without the `tls` feature.

## Interfaces

| Function | Result |
| --- | --- |
| [SM3](function/encryption-compression/sm3.md) | 64 lowercase hexadecimal digest characters |
| [SM2_ENCRYPT](function/encryption-compression/sm2_encrypt.md) | Binary DER ciphertext |
| [SM2_DECRYPT](function/encryption-compression/sm2_decrypt.md) | Binary plaintext |
| [SM2_SIGN](function/encryption-compression/sm2_sign.md) | Binary DER signature |
| [SM2_VERIFY](function/encryption-compression/sm2_verify.md) | Integer 1 or 0 |
| [SM4_ENCRYPT](function/encryption-compression/sm4_encrypt.md) | Traditional-mode binary ciphertext |
| [SM4_DECRYPT](function/encryption-compression/sm4_decrypt.md) | Binary plaintext |
| [SM4_GCM_ENCRYPT](function/encryption-compression/sm4_gcm_encrypt.md) | Binary ciphertext followed by a 16-byte tag |
| [SM4_GCM_DECRYPT](function/encryption-compression/sm4_gcm_decrypt.md) | Authenticated binary plaintext |

## SQL values and errors

Arity is checked first. A supplied SQL NULL argument returns NULL; omitted
optional arguments use the documented defaults. Empty bytes and NULL differ.
Messages use the existing SQL scalar-to-string conversion. Text contributes its
source character set's encoded bytes, including when it comes from a column or
composed expression. BLOB/VARBINARY inputs retain their bytes, including zero
bytes and non-UTF-8 data. Numeric message input follows the existing string
conversion rules.

Keys, IVs, nonces, signatures, user IDs, modes, and AAD require string or binary
values. There is no implicit HEX/Base64 decoding, password folding, truncation,
zero extension, or password KDF. Use `UNHEX()` explicitly to decode hexadecimal
key material. Binary results are not automatically decoded as text. SM3 returns
text with the connection's ordinary digest-result collation rules.

Invalid parameter types, lengths, modes, and key encodings are SQL errors.
Decryption errors are generic and do not reveal padding or authentication
details. Decryption never returns partial unauthenticated plaintext. With a
valid public key, malformed or invalid SM2 signatures return 0; backend setup
failures remain SQL errors. Parameter-count errors use the existing native SQL
function error. Cryptographic failures do not expose backend error stacks or
input values.

## SM2 encoding and identity

The only accepted curve is `sm2p256v1` (the standard SM2 curve). Both encryption
and signing use SM3. Public keys use SubjectPublicKeyInfo, either DER or a single
`PUBLIC KEY` PEM block. Private keys use unencrypted PKCS#8, either DER or a
single `PRIVATE KEY` PEM block. Key containers are limited to 16 KiB.
BER, trailing data, multiple PEM blocks, explicit curve parameters, other
curves, certificates, encrypted private keys, bare scalar/point encodings, and
`EC PRIVATE KEY` containers are rejected. Applications generate and retain
their own keys; the SQL API does not generate or persist private keys.

Ciphertext is ASN.1 DER `SEQUENCE { x INTEGER, y INTEGER, C3 OCTET STRING,
C2 OCTET STRING }`. Signatures use DER `SEQUENCE { r INTEGER, s INTEGER }`.
Bare C1C3C2/C1C2C3 ciphertext and bare `r || s` signatures are unsupported.
SM2 encryption accepts 1..65536 message bytes; empty encryption input is an
error. Signing supports empty messages and incremental hashing of larger input.

Signing and verification bind the SM2 identity and public key through
`e = SM3(ZA || message)`. The omitted identity is the ASCII string
`1234567812345678`, set by wodenbase rather than inherited from a backend default.
An explicitly empty identity means empty bytes. IDs accept 0..8190 bytes.
Verification must use the same identity as signing.

SM2 encryption and signing use fresh backend randomness. They are volatile:
the planner does not fold or deduplicate them, and functional indexes and
generated expressions requiring deterministic functions reject them.

## SM4 modes and authenticated encryption

Every SM4 key is exactly 16 bytes. Traditional modes are explicitly selected
using case-insensitive `ecb`, `cbc`, `ctr`, `cfb128`, or `ofb`. ECB requires an
omitted or empty IV; every other traditional mode requires exactly 16 IV bytes.
ECB and CBC use PKCS#7 padding, including a full padding block for an empty or
block-aligned message. CTR, CFB128, and OFB do not pad. The output has no mode
or IV header; retain those values separately. Traditional modes do not
authenticate ciphertext, and an incorrect key or modified ciphertext may yield
unrecognized corruption instead of an error. CBC IVs must be unpredictable;
stream-mode IVs/counters must not repeat under the same key.

Prefer SM4-GCM for new application encryption. It uses a 12-byte nonce and a
16-byte authentication tag. Store its output (`ciphertext || tag`) and nonce
together. An omitted AAD means empty bytes; decryption must receive the same
AAD. Empty plaintext produces a tag-only 16-byte value. The application must
ensure that a nonce never repeats under the same key.

```sql
SET @key = RANDOM_BYTES(16);
SET @nonce = RANDOM_BYTES(12);
SET @ciphertext = SM4_GCM_ENCRYPT('message', @key, @nonce, 'record-id');
SELECT CONVERT(SM4_GCM_DECRYPT(@ciphertext, @key, @nonce, 'record-id') USING utf8mb4);
```

The existing `block_encryption_mode` variable controls AES only and has no
effect on SM4. GCM is exposed through separate functions; CCM and XTS are not
accepted by the traditional-mode API.

## Operational boundary

Functions run within query memory, packet-size, and cancellation limits. Large
hash and symmetric operations check cancellation between 64 KiB chunks; SM2
public-key encryption/decryption is bounded by the message limit. Errors and
cancellation release operation buffers. Private-key copies and quarantined
decryption buffers owned by the implementation are cleared when released;
ordinary SQL input/result buffers retain their existing lifetime.

Use TLS and bound parameters: the database process necessarily sees SQL keys
and plaintext. Statements containing key-bearing functions are redacted in
automatic SQL logging and observability; this does not make storing a private
key in a table, view definition, or application log safe. Keys are not written
to a new server key store. Application-selected ciphertext remains ordinary
binary data for transactions, WAL, replication, backups, and recovery.

This feature does not enable ShangMi TLS/TLCP, TDE, backup encryption, password
authentication, HSM/KMS integration, or commercial-cryptography certification.
OpenSSL's portable SM4 implementation may use secret-dependent table lookups;
this SQL feature makes no constant-time or hardware-isolation claim. See
[OpenSSL's SM4 implementation notes](https://docs.openssl.org/3.5/man7/EVP_CIPHER-SM4/#notes).

Algorithm behavior follows GB/T 32918.2/4/5 (SM2), GB/T 32905 (SM3), and
GB/T 32907 (SM4). The GCM known-answer tests include
[RFC 8998 Appendix A.1](https://www.rfc-editor.org/rfc/rfc8998#appendix-A.1).
