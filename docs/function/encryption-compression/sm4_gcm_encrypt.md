# `SM4_GCM_ENCRYPT`

## Description

Encrypts and authenticates with SM4-GCM. Returns ciphertext followed by a 16-byte authentication tag. The nonce is not included.

## Syntax

```sql
SM4_GCM_ENCRYPT(data, key, nonce [, aad])
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `data` | Yes | String or scalar | Message bytes; empty input is supported. |
| `key` | Yes | String or binary | Exactly 16 bytes. |
| `nonce` | Yes | String or binary | Exactly 12 bytes; never reuse with the same key. |
| `aad` | No | String or binary | Additional authenticated data; omitted means empty bytes. |

## Return Value

Encrypts and authenticates with SM4-GCM. Returns ciphertext followed by a 16-byte authentication tag. The nonce is not included. Any supplied SQL NULL argument returns NULL after arity validation.

## Examples

```sql
SELECT HEX(SM4_GCM_ENCRYPT('message', @key, @nonce, 'record-id'));
```

## Notes

This is a wodenbase extension. See the [shared ShangMi contract](../../shangmi-functions.md) for byte encoding, errors, limits, key formats, and security boundaries. Keys and binary parameters are not implicitly HEX/Base64 decoded.

## Related Functions

[`SM3`](sm3.md), [`SM2_SIGN`](sm2_sign.md), [`SM4_GCM_ENCRYPT`](sm4_gcm_encrypt.md), [`RANDOM_BYTES`](random_bytes.md).
