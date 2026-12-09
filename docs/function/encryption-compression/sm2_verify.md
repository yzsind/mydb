# `SM2_VERIFY`

## Description

Returns 1 for a valid SM2/SM3 signature and 0 for a malformed or invalid signature. Invalid keys and parameter types are SQL errors.

## Syntax

```sql
SM2_VERIFY(data, signature, public_key [, user_id])
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `data` | Yes | String or scalar | Original message bytes. |
| `signature` | Yes | String or binary | ASN.1 DER (r,s) signature. |
| `public_key` | Yes | String or binary | PEM or DER SubjectPublicKeyInfo for sm2p256v1. |
| `user_id` | No | String or binary | Must match signing; default ASCII 1234567812345678; 0..8190 bytes. |

## Return Value

Returns 1 for a valid SM2/SM3 signature and 0 for a malformed or invalid signature. Invalid keys and parameter types are SQL errors. Any supplied SQL NULL argument returns NULL after arity validation.

## Examples

```sql
SELECT SM2_VERIFY('message', @signature, @public_key, 'application-id');
```

## Notes

This is a wodenbase extension. See the [shared ShangMi contract](../../shangmi-functions.md) for byte encoding, errors, limits, key formats, and security boundaries. Keys and binary parameters are not implicitly HEX/Base64 decoded.

## Related Functions

[`SM3`](sm3.md), [`SM2_SIGN`](sm2_sign.md), [`SM4_GCM_ENCRYPT`](sm4_gcm_encrypt.md), [`RANDOM_BYTES`](random_bytes.md).
