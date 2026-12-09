# `SM2_SIGN`

## Description

Signs message bytes using SM2 with SM3 and returns an ASN.1 DER (r,s) signature. Each call uses fresh randomness.

## Syntax

```sql
SM2_SIGN(data, private_key [, user_id])
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `data` | Yes | String or scalar | Message; empty input is supported. |
| `private_key` | Yes | String or binary | Unencrypted PEM or DER PKCS#8 for sm2p256v1. |
| `user_id` | No | String or binary | Default ASCII 1234567812345678; explicit empty bytes mean an empty ID; maximum 8190 bytes. |

## Return Value

Signs message bytes using SM2 with SM3 and returns an ASN.1 DER (r,s) signature. Each call uses fresh randomness. Any supplied SQL NULL argument returns NULL after arity validation.

## Examples

```sql
SELECT HEX(SM2_SIGN('message', @private_key, 'application-id'));
```

## Notes

This is a wodenbase extension. See the [shared ShangMi contract](../../shangmi-functions.md) for byte encoding, errors, limits, key formats, and security boundaries. Keys and binary parameters are not implicitly HEX/Base64 decoded.

## Related Functions

[`SM3`](sm3.md), [`SM2_SIGN`](sm2_sign.md), [`SM4_GCM_ENCRYPT`](sm4_gcm_encrypt.md), [`RANDOM_BYTES`](random_bytes.md).
