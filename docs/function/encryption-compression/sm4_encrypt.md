# `SM4_ENCRYPT`

## Description

Encrypts with SM4 using an explicit traditional mode. Returns binary ciphertext without an IV or mode header.

## Syntax

```sql
SM4_ENCRYPT(data, key, mode [, iv])
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `data` | Yes | String or scalar | Message bytes; empty input is supported. |
| `key` | Yes | String or binary | Exactly 16 bytes; no password folding or KDF. |
| `mode` | Yes | String or binary | Case-insensitive ecb, cbc, ctr, cfb128, or ofb. |
| `iv` | For non-ECB | String or binary | Exactly 16 bytes for non-ECB; omit or supply empty bytes for ECB. |

## Return Value

Encrypts with SM4 using an explicit traditional mode. Returns binary ciphertext without an IV or mode header. Any supplied SQL NULL argument returns NULL after arity validation.

## Examples

```sql
SELECT HEX(SM4_ENCRYPT('message', RANDOM_BYTES(16), 'cbc', RANDOM_BYTES(16)));
```

## Notes

This is a wodenbase extension. See the [shared ShangMi contract](../../shangmi-functions.md) for byte encoding, errors, limits, key formats, and security boundaries. Keys and binary parameters are not implicitly HEX/Base64 decoded.

ECB/CBC use PKCS#7 padding; CTR/CFB128/OFB do not use padding. Traditional modes do not authenticate ciphertext; use the GCM functions for authenticated encryption.

## Related Functions

[`SM3`](sm3.md), [`SM2_SIGN`](sm2_sign.md), [`SM4_GCM_ENCRYPT`](sm4_gcm_encrypt.md), [`RANDOM_BYTES`](random_bytes.md).
