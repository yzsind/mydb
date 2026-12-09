# `SM2_DECRYPT`

## Description

Authenticates and decrypts ASN.1 DER SM2 ciphertext. Returns binary plaintext.

## Syntax

```sql
SM2_DECRYPT(ciphertext, private_key)
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `ciphertext` | Yes | String or binary | DER SEQUENCE of x, y, C3, C2. |
| `private_key` | Yes | String or binary | Unencrypted PEM or DER PKCS#8 for sm2p256v1. |

## Return Value

Authenticates and decrypts ASN.1 DER SM2 ciphertext. Returns binary plaintext. Any supplied SQL NULL argument returns NULL after arity validation.

## Examples

```sql
SELECT SM2_DECRYPT(@ciphertext, @private_key);
```

## Notes

This is a wodenbase extension. See the [shared ShangMi contract](../../shangmi-functions.md) for byte encoding, errors, limits, key formats, and security boundaries. Keys and binary parameters are not implicitly HEX/Base64 decoded.

## Related Functions

[`SM3`](sm3.md), [`SM2_SIGN`](sm2_sign.md), [`SM4_GCM_ENCRYPT`](sm4_gcm_encrypt.md), [`RANDOM_BYTES`](random_bytes.md).
