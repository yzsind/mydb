# `SM4_GCM_DECRYPT`

## Description

Authenticates SM4-GCM ciphertext and returns binary plaintext only after successful authentication. Authentication failure is a generic SQL error.

## Syntax

```sql
SM4_GCM_DECRYPT(ciphertext_and_tag, key, nonce [, aad])
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `ciphertext_and_tag` | Yes | String or binary | Ciphertext followed by the complete 16-byte tag; at least 16 bytes. |
| `key` | Yes | String or binary | Exactly 16 bytes. |
| `nonce` | Yes | String or binary | Exactly 12 bytes; must match encryption. |
| `aad` | No | String or binary | Must match encryption; omitted means empty bytes. |

## Return Value

Authenticates SM4-GCM ciphertext and returns binary plaintext only after successful authentication. Authentication failure is a generic SQL error. Any supplied SQL NULL argument returns NULL after arity validation.

## Examples

```sql
SELECT SM4_GCM_DECRYPT(@ciphertext_and_tag, @key, @nonce, 'record-id');
```

## Notes

This is a wodenbase extension. See the [shared ShangMi contract](../../shangmi-functions.md) for byte encoding, errors, limits, key formats, and security boundaries. Keys and binary parameters are not implicitly HEX/Base64 decoded.

## Related Functions

[`SM3`](sm3.md), [`SM2_SIGN`](sm2_sign.md), [`SM4_GCM_ENCRYPT`](sm4_gcm_encrypt.md), [`RANDOM_BYTES`](random_bytes.md).
