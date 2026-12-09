# `SM4_DECRYPT`

## Description

Decrypts SM4 traditional-mode ciphertext and returns binary plaintext. Invalid block lengths or PKCS#7 padding cause a generic SQL error.

## Syntax

```sql
SM4_DECRYPT(ciphertext, key, mode [, iv])
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `ciphertext` | Yes | String or binary | Ciphertext produced using the same mode and padding. |
| `key` | Yes | String or binary | Exactly 16 bytes. |
| `mode` | Yes | String or binary | Case-insensitive ecb, cbc, ctr, cfb128, or ofb. |
| `iv` | For non-ECB | String or binary | Exactly 16 bytes for non-ECB; omit or supply empty bytes for ECB. |

## Return Value

Decrypts SM4 traditional-mode ciphertext and returns binary plaintext. Invalid block lengths or PKCS#7 padding cause a generic SQL error. Any supplied SQL NULL argument returns NULL after arity validation.

## Examples

```sql
SELECT SM4_DECRYPT(@ciphertext, @key, 'cbc', @iv);
```

## Notes

This is a wodenbase extension. See the [shared ShangMi contract](../../shangmi-functions.md) for byte encoding, errors, limits, key formats, and security boundaries. Keys and binary parameters are not implicitly HEX/Base64 decoded.

ECB/CBC use PKCS#7 padding; CTR/CFB128/OFB do not use padding. Traditional modes do not authenticate ciphertext; use the GCM functions for authenticated encryption.

## Related Functions

[`SM3`](sm3.md), [`SM2_SIGN`](sm2_sign.md), [`SM4_GCM_ENCRYPT`](sm4_gcm_encrypt.md), [`RANDOM_BYTES`](random_bytes.md).
