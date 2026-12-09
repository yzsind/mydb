# `SM3`

## Description

Returns the 256-bit SM3 digest as 64 lowercase hexadecimal characters.

## Syntax

```sql
SM3(data)
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `data` | Yes | String or scalar | Message bytes; numeric input uses the existing SQL string conversion. |

## Return Value

Returns the 256-bit SM3 digest as 64 lowercase hexadecimal characters. Any supplied SQL NULL argument returns NULL after arity validation.

## Examples

```sql
SELECT SM3('abc');
```

## Notes

This is a wodenbase extension. See the [shared ShangMi contract](../../shangmi-functions.md) for byte encoding, errors, limits, key formats, and security boundaries. Keys and binary parameters are not implicitly HEX/Base64 decoded.

SM3 is a message digest, not encryption or a password hashing scheme.

## Related Functions

[`SM3`](sm3.md), [`SM2_SIGN`](sm2_sign.md), [`SM4_GCM_ENCRYPT`](sm4_gcm_encrypt.md), [`RANDOM_BYTES`](random_bytes.md).
