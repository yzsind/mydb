# `SM2_ENCRYPT`

## Description

Encrypts 1..65536 message bytes with an SM2 public key and SM3. Returns ASN.1 DER ciphertext.

## Syntax

```sql
SM2_ENCRYPT(data, public_key)
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `data` | Yes | String or scalar | Nonempty message, at most 65536 bytes. |
| `public_key` | Yes | String or binary | PEM or DER SubjectPublicKeyInfo for sm2p256v1. |

## Return Value

Encrypts 1..65536 message bytes with an SM2 public key and SM3. Returns ASN.1 DER ciphertext. Any supplied SQL NULL argument returns NULL after arity validation.

## Examples

```sql
SELECT HEX(SM2_ENCRYPT('message', @public_key));
```

## Notes

This is a wodenbase extension. See the [shared ShangMi contract](../../shangmi-functions.md) for byte encoding, errors, limits, key formats, and security boundaries. Keys and binary parameters are not implicitly HEX/Base64 decoded.

## Related Functions

[`SM3`](sm3.md), [`SM2_SIGN`](sm2_sign.md), [`SM4_GCM_ENCRYPT`](sm4_gcm_encrypt.md), [`RANDOM_BYTES`](random_bytes.md).
