//! ShangMi SQL primitives. All cryptographic arithmetic is delegated to OpenSSL.
//! Keys and unauthenticated plaintext never enter a process-wide cache.

use super::*;
use base64::Engine;
use openssl::{
    bn::{BigNum, BigNumContext},
    cipher::Cipher,
    cipher_ctx::CipherCtx,
    ec::{EcGroup, EcKey, EcKeyRef, EcPoint},
    hash::{Hasher, MessageDigest},
    md::Md,
    nid::Nid,
    pkey::{HasPublic, PKey, Private, Public},
    pkey_ctx::PkeyCtx,
};
use zeroize::{Zeroize, Zeroizing};

pub(crate) const MAX_SM2_MESSAGE: usize = 65_536;
const MAX_KEY: usize = 16 * 1024;
const CHUNK: usize = 64 * 1024;
const DEFAULT_ID: &[u8] = b"1234567812345678";

// The slots exist only inside an expression execution scope, including a
// worker's captured scope. They are bounded, charged, and cleared at its end;
// neither prepared plans nor idle worker threads retain imported keys.
type CacheCharge = crate::engine::executor::mem_budget::ControlledMemoryCharge;
struct CachedKey<T> {
    encoded: Zeroizing<Vec<u8>>,
    key: PKey<T>,
    _charge: CacheCharge,
}
#[derive(Default)]
struct KeyCache {
    public: Option<CachedKey<Public>>,
    private: Option<CachedKey<Private>>,
    za: Option<(Vec<u8>, Vec<u8>, [u8; 32], CacheCharge)>,
}
thread_local! {
    static SCOPE_DEPTH: Cell<usize> = const { Cell::new(0) };
    static KEYS: std::cell::RefCell<Option<KeyCache>> = const { std::cell::RefCell::new(None) };
}
pub(crate) struct ExecutionScope;
impl ExecutionScope {
    pub(crate) fn enter() -> Self {
        SCOPE_DEPTH.with(|depth| depth.set(depth.get() + 1));
        Self
    }
}
impl Drop for ExecutionScope {
    fn drop(&mut self) {
        SCOPE_DEPTH.with(|depth| {
            depth.set(depth.get() - 1);
            if depth.get() == 0 {
                KEYS.with(|keys| *keys.borrow_mut() = None);
            }
        });
    }
}
fn cache_charge(bytes: usize) -> Result<CacheCharge, QueryError> {
    CacheCharge::try_new(
        crate::engine::executor::mem_budget::ControlledMemoryCategory::StorageScratch,
        bytes,
    )
}

fn unqualified(name: &str) -> &str {
    if name
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("sys."))
    {
        &name[4..]
    } else {
        name
    }
}

pub(crate) fn is_key_function(name: &str) -> bool {
    let name = unqualified(name);
    if !name.get(..3).is_some_and(|prefix| {
        prefix.eq_ignore_ascii_case("sm2") || prefix.eq_ignore_ascii_case("sm4")
    }) {
        return false;
    }
    [
        "SM2_ENCRYPT",
        "SM2_DECRYPT",
        "SM2_SIGN",
        "SM2_VERIFY",
        "SM4_ENCRYPT",
        "SM4_DECRYPT",
        "SM4_GCM_ENCRYPT",
        "SM4_GCM_DECRYPT",
    ]
    .iter()
    .any(|candidate| name.eq_ignore_ascii_case(candidate))
}

pub(crate) fn is_volatile(name: &str) -> bool {
    let name = unqualified(name);
    name.eq_ignore_ascii_case("SM2_ENCRYPT") || name.eq_ignore_ascii_case("SM2_SIGN")
}

fn invalid() -> QueryError {
    crate::error::catalog::ER_WRONG_PARAMETERS_TO_NATIVE_FCT
        .error("Invalid ShangMi function parameters or encoding")
}

fn failed() -> QueryError {
    crate::error::catalog::ER_UNKNOWN_ERROR.error("ShangMi cryptographic operation failed")
}

fn bytes(value: &Value) -> Result<&[u8], QueryError> {
    match value {
        Value::Bytes(v) => Ok(v),
        Value::SmallString(v) => Ok(v.as_slice()),
        Value::String(v) => Ok(v.as_bytes()),
        _ => Err(invalid()),
    }
}

pub(crate) fn arity(name: &str, count: usize) -> Result<(), QueryError> {
    let (min, max) = match name {
        "SM2_ENCRYPT" | "SM2_DECRYPT" => (2, 2),
        "SM2_SIGN" => (2, 3),
        "SM2_VERIFY" | "SM4_ENCRYPT" | "SM4_DECRYPT" | "SM4_GCM_ENCRYPT" | "SM4_GCM_DECRYPT" => {
            (3, 4)
        }
        _ => return Err(invalid()),
    };
    if (min..=max).contains(&count) {
        Ok(())
    } else {
        Err(
            crate::error::catalog::ER_WRONG_PARAMCOUNT_TO_NATIVE_FCT.error(format!(
                "Incorrect parameter count in the call to native function '{name}'"
            )),
        )
    }
}

pub(crate) fn eval_values(name: &str, values: &[Value]) -> Result<Value, QueryError> {
    arity(name, values.len())?;
    if values.iter().any(|v| matches!(v, Value::Null)) {
        return Ok(Value::Null);
    }
    crate::engine::cancel::check_cancelled()?;
    let data = if matches!(name, "SM2_DECRYPT" | "SM4_DECRYPT" | "SM4_GCM_DECRYPT") {
        std::borrow::Cow::Borrowed(bytes(&values[0])?)
    } else {
        value_bytes_ref(&values[0])
    };
    if name == "SM2_ENCRYPT" && !(1..=MAX_SM2_MESSAGE).contains(&data.len()) {
        return Err(invalid());
    }
    let key_size = if name.starts_with("SM2_") {
        let key = bytes(&values[if name == "SM2_VERIFY" { 2 } else { 1 }])?;
        if key.is_empty() || key.len() > MAX_KEY {
            return Err(invalid());
        }
        key.len()
    } else {
        16
    };
    let bound = match name {
        "SM2_SIGN" => 72,
        "SM2_VERIFY" => 1,
        "SM2_DECRYPT" => ciphertext_size(&data).ok_or_else(failed)?,
        _ => data.len().checked_add(256).ok_or_else(invalid)?,
    };
    let packet = crate::engine::sysvar::builtin::connection::max_allowed_packet_bytes();
    // Block and DER work buffers need a small framing allowance; the exact
    // result is checked below. Never allocate proportional to an untrusted DER length.
    if (bound as u64) > packet.saturating_add(256) {
        return Err(invalid());
    }
    // Reserve the output, quarantine and bounded OpenSSL/key parsing workspace
    // before allocating. The returned Value is adopted by the caller's budget.
    // SM2's backend keeps both its KDF mask and ASN.1 C2 copy live alongside
    // the destination. Include those allocations and EC workspace explicitly.
    let sm2 = name.starts_with("SM2_");
    let _charge = crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new(
        crate::engine::executor::mem_budget::ControlledMemoryCategory::StorageScratch,
        bound
            .checked_mul(if sm2 { 4 } else { 2 })
            .and_then(|v| v.checked_add(key_size * 3 + if sm2 { CHUNK } else { 8192 }))
            .ok_or_else(invalid)?,
    )?;
    let mut result = match name {
        "SM4_ENCRYPT" | "SM4_DECRYPT" => {
            let key = bytes(&values[1])?;
            let mode = bytes(&values[2])?;
            let mode = std::str::from_utf8(mode).map_err(|_| invalid())?;
            let index = if mode.eq_ignore_ascii_case("ecb") {
                0
            } else if mode.eq_ignore_ascii_case("cbc") {
                1
            } else if mode.eq_ignore_ascii_case("ctr") {
                2
            } else if mode.eq_ignore_ascii_case("cfb128") {
                3
            } else if mode.eq_ignore_ascii_case("ofb") {
                4
            } else {
                return Err(invalid());
            };
            let iv = values.get(3).map(bytes).transpose()?.unwrap_or_default();
            if key.len() != 16 || (index == 0 && !iv.is_empty()) || (index != 0 && iv.len() != 16) {
                return Err(invalid());
            }
            Value::Bytes(sm4(&data, key, index, iv, &[], name == "SM4_ENCRYPT")?)
        }
        "SM4_GCM_ENCRYPT" | "SM4_GCM_DECRYPT" => {
            let key = bytes(&values[1])?;
            let nonce = bytes(&values[2])?;
            let aad = values.get(3).map(bytes).transpose()?.unwrap_or_default();
            if key.len() != 16 || nonce.len() != 12 {
                return Err(invalid());
            }
            Value::Bytes(sm4(&data, key, 5, nonce, aad, name == "SM4_GCM_ENCRYPT")?)
        }
        "SM2_ENCRYPT" => {
            if data.is_empty() || data.len() > MAX_SM2_MESSAGE {
                return Err(invalid());
            }
            let key = public_key(bytes(&values[1])?)?;
            let mut ctx = PkeyCtx::new(&key).map_err(|_| failed())?;
            ctx.encrypt_init().map_err(|_| failed())?;
            let mut out = vec![0; bound];
            let n = ctx.encrypt(&data, Some(&mut out)).map_err(|_| failed())?;
            out.truncate(n);
            Value::Bytes(out)
        }
        "SM2_DECRYPT" => {
            let size = ciphertext_size(&data).ok_or_else(failed)?;
            let key = private_key(bytes(&values[1])?)?;
            let mut ctx = PkeyCtx::new(&key).map_err(|_| failed())?;
            ctx.decrypt_init().map_err(|_| failed())?;
            let mut out = Zeroizing::new(vec![0; size]);
            let n = ctx.decrypt(&data, Some(&mut out)).map_err(|_| failed())?;
            out.truncate(n);
            crate::engine::cancel::check_cancelled()?;
            Value::Bytes(std::mem::take(&mut *out))
        }
        "SM2_SIGN" => {
            let key = private_key(bytes(&values[1])?)?;
            let id = user_id(values.get(2))?;
            let e = signing_digest(&key, id, &data)?;
            let mut ctx = PkeyCtx::new(&key).map_err(|_| failed())?;
            ctx.sign_init().map_err(|_| failed())?;
            ctx.set_signature_md(Md::sm3()).map_err(|_| failed())?;
            let mut out = vec![0; 72];
            let n = ctx.sign(&e, Some(&mut out)).map_err(|_| failed())?;
            out.truncate(n);
            Value::Bytes(out)
        }
        "SM2_VERIFY" => {
            let signature = bytes(&values[1])?;
            let key = public_key(bytes(&values[2])?)?;
            let id = user_id(values.get(3))?;
            if !valid_signature(signature) {
                return Ok(Value::Int(0));
            }
            let e = signing_digest(&key, id, &data)?;
            let mut ctx = PkeyCtx::new(&key).map_err(|_| failed())?;
            ctx.verify_init().map_err(|_| failed())?;
            ctx.set_signature_md(Md::sm3()).map_err(|_| failed())?;
            // Malformed or mathematically invalid signatures are verification
            // failures. Initialization/backend failures above remain SQL errors.
            Value::Int(i64::from(ctx.verify(&e, signature).unwrap_or(false)))
        }
        _ => return Err(invalid()),
    };
    let status = crate::engine::cancel::check_cancelled().and_then(|()| {
        if matches!(&result, Value::Bytes(v) if v.len() as u64 > packet) {
            Err(invalid())
        } else {
            Ok(())
        }
    });
    if let Err(error) = status {
        if let Value::Bytes(bytes) = &mut result {
            bytes.zeroize();
        }
        return Err(error);
    }
    Ok(result)
}

fn user_id(value: Option<&Value>) -> Result<&[u8], QueryError> {
    let id = value.map(bytes).transpose()?.unwrap_or(DEFAULT_ID);
    if id.len() > 8190 {
        return Err(invalid());
    }
    Ok(id)
}

fn sm4(
    data: &[u8],
    key: &[u8],
    mode: usize,
    iv: &[u8],
    aad: &[u8],
    encrypt: bool,
) -> Result<Vec<u8>, QueryError> {
    static CIPHERS: std::sync::OnceLock<[Option<Cipher>; 6]> = std::sync::OnceLock::new();
    let ciphers = CIPHERS.get_or_init(|| {
        [
            "SM4-ECB", "SM4-CBC", "SM4-CTR", "SM4-CFB", "SM4-OFB", "SM4-GCM",
        ]
        .map(|name| Cipher::fetch(None, name, None).ok())
    });
    let cipher = ciphers[mode].as_ref().ok_or_else(failed)?;
    let mut ctx = CipherCtx::new().map_err(|_| failed())?;
    let iv = (mode != 0).then_some(iv);
    if encrypt {
        ctx.encrypt_init(Some(cipher), Some(key), iv)
    } else {
        ctx.decrypt_init(Some(cipher), Some(key), iv)
    }
    .map_err(|_| failed())?;
    ctx.set_padding(mode < 2);
    let payload = if mode == 5 {
        if !encrypt {
            let split = data.len().checked_sub(16).ok_or_else(failed)?;
            ctx.set_tag(&data[split..]).map_err(|_| failed())?;
            &data[..split]
        } else {
            data
        }
    } else {
        data
    };
    if mode < 2 && !encrypt && (payload.is_empty() || payload.len() % 16 != 0) {
        return Err(failed());
    }
    if mode == 5 {
        for part in aad.chunks(CHUNK) {
            crate::engine::cancel::check_cancelled()?;
            ctx.cipher_update(part, None).map_err(|_| failed())?;
        }
    }
    let mut out = Zeroizing::new(vec![0; payload.len().checked_add(32).ok_or_else(invalid)?]);
    let mut n = 0;
    for part in payload.chunks(CHUNK) {
        crate::engine::cancel::check_cancelled()?;
        n += ctx
            .cipher_update(part, Some(&mut out[n..]))
            .map_err(|_| failed())?;
    }
    n += ctx.cipher_final(&mut out[n..]).map_err(|_| failed())?;
    if mode == 5 && encrypt {
        ctx.tag(&mut out[n..n + 16]).map_err(|_| failed())?;
        n += 16;
    }
    out.truncate(n);
    crate::engine::cancel::check_cancelled()?;
    Ok(std::mem::take(&mut *out))
}

pub(crate) fn sm3_digest(parts: &[&[u8]]) -> Result<[u8; 32], QueryError> {
    let mut hash = Hasher::new(MessageDigest::sm3()).map_err(|_| failed())?;
    for part in parts {
        for chunk in part.chunks(CHUNK) {
            crate::engine::cancel::check_cancelled()?;
            hash.update(chunk).map_err(|_| failed())?;
        }
    }
    let digest = hash.finish().map_err(|_| failed())?;
    digest.as_ref().try_into().map_err(|_| failed())
}

fn signing_digest<T: HasPublic>(
    key: &PKey<T>,
    id: &[u8],
    message: &[u8],
) -> Result<[u8; 32], QueryError> {
    let encoded = key.public_key_to_der().map_err(|_| failed())?;
    if let Some(za) = KEYS.with(|keys| {
        keys.borrow()
            .as_ref()
            .and_then(|cache| cache.za.as_ref())
            .filter(|(public, previous_id, _, _)| public == &encoded && previous_id == id)
            .map(|(_, _, za, _)| *za)
    }) {
        return sm3_digest(&[&za, message]);
    }
    let ec = public_ec_key(key)?;
    let za = compute_za(&ec, id)?;
    if SCOPE_DEPTH.with(|depth| depth.get() != 0) {
        let charge = cache_charge(encoded.len() + id.len() + za.len())?;
        KEYS.with(|keys| {
            keys.borrow_mut().get_or_insert_with(KeyCache::default).za =
                Some((encoded, id.to_vec(), za, charge))
        });
    }
    sm3_digest(&[&za, message])
}

fn compute_za<T: HasPublic>(key: &EcKeyRef<T>, id: &[u8]) -> Result<[u8; 32], QueryError> {
    let group = key.group();
    let mut ctx = BigNumContext::new().map_err(|_| failed())?;
    let mut p = BigNum::new().map_err(|_| failed())?;
    let mut a = BigNum::new().map_err(|_| failed())?;
    let mut b = BigNum::new().map_err(|_| failed())?;
    group
        .components_gfp(&mut p, &mut a, &mut b, &mut ctx)
        .map_err(|_| failed())?;
    let mut xg = BigNum::new().map_err(|_| failed())?;
    let mut yg = BigNum::new().map_err(|_| failed())?;
    group
        .generator_opt()
        .ok_or_else(invalid)?
        .affine_coordinates_gfp(group, &mut xg, &mut yg, &mut ctx)
        .map_err(|_| failed())?;
    let mut xa = BigNum::new().map_err(|_| failed())?;
    let mut ya = BigNum::new().map_err(|_| failed())?;
    key.public_key()
        .affine_coordinates_gfp(group, &mut xa, &mut ya, &mut ctx)
        .map_err(|_| failed())?;
    let entl = ((id.len() * 8) as u16).to_be_bytes();
    let coordinates =
        [&a, &b, &xg, &yg, &xa, &ya].map(|v| v.to_vec_padded(32).map_err(|_| failed()));
    let coordinates = coordinates.into_iter().collect::<Result<Vec<_>, _>>()?;
    sm3_digest(&[
        &entl,
        id,
        &coordinates[0],
        &coordinates[1],
        &coordinates[2],
        &coordinates[3],
        &coordinates[4],
        &coordinates[5],
    ])
}

// Definite-length, minimally encoded DER only. This framing check prevents
// OpenSSL's permissive decoders from accepting trailing data and BER lengths.
struct Der<'a>(&'a [u8]);
impl<'a> Der<'a> {
    fn item(&mut self, tag: u8) -> Option<&'a [u8]> {
        let (&actual, rest) = self.0.split_first()?;
        if actual != tag {
            return None;
        }
        let (&first, mut rest) = rest.split_first()?;
        let length = if first < 128 {
            usize::from(first)
        } else {
            let n = usize::from(first & 127);
            if n == 0 || n > std::mem::size_of::<usize>() || rest.first() == Some(&0) {
                return None;
            }
            let raw = rest.get(..n)?;
            rest = &rest[n..];
            let size = raw.iter().try_fold(0usize, |v, b| {
                v.checked_mul(256)?.checked_add(usize::from(*b))
            })?;
            if size < 128 {
                return None;
            }
            size
        };
        let content = rest.get(..length)?;
        self.0 = &rest[length..];
        Some(content)
    }
    fn done(&self) -> bool {
        self.0.is_empty()
    }
}

fn integer(raw: &[u8]) -> bool {
    !raw.is_empty() && raw[0] & 128 == 0 && !(raw.len() > 1 && raw[0] == 0 && raw[1] & 128 == 0)
}

fn canonical_der(raw: &[u8], depth: usize) -> bool {
    if depth > 16 {
        return false;
    }
    let mut cursor = Der(raw);
    while let Some(&tag) = cursor.0.first() {
        let Some(content) = cursor.item(tag) else {
            return false;
        };
        if tag & 31 == 31 {
            return false;
        }
        if tag & 32 != 0 && !canonical_der(content, depth + 1) {
            return false;
        }
        if tag == 2 && !integer(content) {
            return false;
        }
        if tag == 3
            && (content.is_empty()
                || content[0] > 7
                || (content.len() == 1 && content[0] != 0)
                || (content.len() > 1
                    && content[0] != 0
                    && content[content.len() - 1] & ((1 << content[0]) - 1) != 0))
        {
            return false;
        }
    }
    true
}

fn sequence(raw: &[u8]) -> Option<Der<'_>> {
    let mut cursor = Der(raw);
    let body = cursor.item(0x30)?;
    cursor.done().then_some(Der(body))
}

fn key_der(raw: &[u8], private: bool) -> Result<Zeroizing<Vec<u8>>, QueryError> {
    if raw.is_empty() || raw.len() > MAX_KEY {
        return Err(invalid());
    }
    let label = if private { "PRIVATE KEY" } else { "PUBLIC KEY" };
    let der = if raw.first() == Some(&0x30) {
        Zeroizing::new(raw.to_vec())
    } else {
        let text = std::str::from_utf8(raw).map_err(|_| invalid())?.trim();
        let body = text
            .strip_prefix(&format!("-----BEGIN {label}-----"))
            .and_then(|v| v.strip_suffix(&format!("-----END {label}-----")))
            .ok_or_else(invalid)?;
        let encoded = Zeroizing::new(
            body.bytes()
                .filter(|b| !b.is_ascii_whitespace())
                .collect::<Vec<_>>(),
        );
        Zeroizing::new(
            base64::engine::general_purpose::STANDARD
                .decode(&*encoded)
                .map_err(|_| invalid())?,
        )
    };
    if !canonical_der(&der, 0) {
        return Err(invalid());
    }
    let mut top = sequence(&der).ok_or_else(invalid)?;
    if private && top.item(2) != Some(&[0][..]) {
        return Err(invalid());
    }
    let mut algorithm = Der(top.item(0x30).ok_or_else(invalid)?);
    // id-ecPublicKey and the named SM2 curve; explicit domain parameters and
    // every other curve/key algorithm are deliberately excluded.
    if algorithm.item(6) != Some(&[0x2a, 0x86, 0x48, 0xce, 0x3d, 2, 1][..])
        || algorithm.item(6) != Some(&[0x2a, 0x81, 0x1c, 0xcf, 0x55, 1, 0x82, 0x2d][..])
        || !algorithm.done()
    {
        return Err(invalid());
    }
    let content = top.item(if private { 4 } else { 3 }).ok_or_else(invalid)?;
    if !top.done() || (private && !canonical_der(content, 0)) {
        return Err(invalid());
    }
    Ok(der)
}

fn public_key(raw: &[u8]) -> Result<PKey<Public>, QueryError> {
    if let Some(key) = KEYS.with(|keys| {
        keys.borrow()
            .as_ref()
            .and_then(|cache| cache.public.as_ref())
            .filter(|cached| cached.encoded.as_slice() == raw)
            .map(|cached| cached.key.clone())
    }) {
        return Ok(key);
    }
    let der = key_der(raw, false)?;
    let key = PKey::public_key_from_der(&der).map_err(|_| invalid())?;
    public_ec_key(&key)?;
    if SCOPE_DEPTH.with(|depth| depth.get() != 0) {
        let charge = cache_charge(raw.len() * 3 + 4096)?;
        KEYS.with(|keys| {
            keys.borrow_mut()
                .get_or_insert_with(KeyCache::default)
                .public = Some(CachedKey {
                encoded: Zeroizing::new(raw.to_vec()),
                key: key.clone(),
                _charge: charge,
            })
        });
    }
    Ok(key)
}

fn private_key(raw: &[u8]) -> Result<PKey<Private>, QueryError> {
    if let Some(key) = KEYS.with(|keys| {
        keys.borrow()
            .as_ref()
            .and_then(|cache| cache.private.as_ref())
            .filter(|cached| cached.encoded.as_slice() == raw)
            .map(|cached| cached.key.clone())
    }) {
        return Ok(key);
    }
    let der = key_der(raw, true)?;
    let key = PKey::private_key_from_pkcs8(&der).map_err(|_| invalid())?;
    check_private(&der, &key)?;
    if SCOPE_DEPTH.with(|depth| depth.get() != 0) {
        let charge = cache_charge(raw.len() * 3 + 4096)?;
        KEYS.with(|keys| {
            keys.borrow_mut()
                .get_or_insert_with(KeyCache::default)
                .private = Some(CachedKey {
                encoded: Zeroizing::new(raw.to_vec()),
                key: key.clone(),
                _charge: charge,
            })
        });
    }
    Ok(key)
}

// Provider SM2 keys intentionally do not support EVP_PKEY_get1_EC_KEY.
// Decode the standard SPKI point through safe EC interfaces instead of using
// that legacy accessor or reclassifying the key as generic ECDSA.
fn public_ec_key<T: HasPublic>(key: &PKey<T>) -> Result<EcKey<Public>, QueryError> {
    let der = key.public_key_to_der().map_err(|_| invalid())?;
    let der = key_der(&der, false)?;
    let mut top = sequence(&der).ok_or_else(invalid)?;
    top.item(0x30).ok_or_else(invalid)?;
    let point = top.item(3).ok_or_else(invalid)?;
    if point.first() != Some(&0) {
        return Err(invalid());
    }
    let group = EcGroup::from_curve_name(Nid::SM2).map_err(|_| failed())?;
    let mut ctx = BigNumContext::new().map_err(|_| failed())?;
    let point = EcPoint::from_bytes(&group, &point[1..], &mut ctx).map_err(|_| invalid())?;
    if point.is_infinity(&group) {
        return Err(invalid());
    }
    let ec = EcKey::from_public_key(&group, &point).map_err(|_| invalid())?;
    ec.check_key().map_err(|_| invalid())?;
    Ok(ec)
}

fn check_private(der: &[u8], key: &PKey<Private>) -> Result<(), QueryError> {
    let mut top = sequence(der).ok_or_else(invalid)?;
    top.item(2).ok_or_else(invalid)?;
    top.item(0x30).ok_or_else(invalid)?;
    let mut sec1 = sequence(top.item(4).ok_or_else(invalid)?).ok_or_else(invalid)?;
    if sec1.item(2) != Some(&[1][..]) {
        return Err(invalid());
    }
    let scalar = sec1.item(4).ok_or_else(invalid)?;
    if scalar.len() != 32 {
        return Err(invalid());
    }
    if sec1.0.first() == Some(&0xa0) {
        let mut parameters = Der(sec1.item(0xa0).ok_or_else(invalid)?);
        if parameters.item(6) != Some(&[0x2a, 0x81, 0x1c, 0xcf, 0x55, 1, 0x82, 0x2d][..])
            || !parameters.done()
        {
            return Err(invalid());
        }
    }
    if sec1.0.first() == Some(&0xa1) {
        let mut public = Der(sec1.item(0xa1).ok_or_else(invalid)?);
        public.item(3).ok_or_else(invalid)?;
        if !public.done() {
            return Err(invalid());
        }
    }
    if !sec1.done() {
        return Err(invalid());
    }
    let ec = public_ec_key(key)?;
    let mut private_scalar = BigNum::new_secure().map_err(|_| failed())?;
    private_scalar.set_const_time();
    private_scalar
        .copy_from_slice(scalar)
        .map_err(|_| invalid())?;
    let private = EcKey::from_private_components(ec.group(), &private_scalar, ec.public_key())
        .map_err(|_| invalid())?;
    private.check_key().map_err(|_| invalid())
}

fn valid_signature(raw: &[u8]) -> bool {
    if !(8..=72).contains(&raw.len()) {
        return false;
    }
    let Some(mut seq) = sequence(raw) else {
        return false;
    };
    for _ in 0..2 {
        let Some(n) = seq.item(2) else {
            return false;
        };
        if n.len() > 33 || !integer(n) {
            return false;
        }
    }
    seq.done()
}

fn ciphertext_size(raw: &[u8]) -> Option<usize> {
    if raw.len() > MAX_SM2_MESSAGE + 256 {
        return None;
    }
    let mut seq = sequence(raw)?;
    for _ in 0..2 {
        let n = seq.item(2)?;
        if n.len() > 33 || !integer(n) {
            return None;
        }
    }
    if seq.item(4)?.len() != 32 {
        return None;
    }
    let n = seq.item(4)?.len();
    (seq.done() && (1..=MAX_SM2_MESSAGE).contains(&n)).then_some(n)
}

#[cfg(test)]
mod tests;

/// Bounded format and authenticated-decryption surface for cargo-fuzz.
#[cfg(feature = "fuzzing")]
pub(crate) fn fuzz_formats(input: &[u8]) {
    let raw = &input[..input.len().min(MAX_SM2_MESSAGE + 256)];
    canonical_der(raw, 0);
    valid_signature(raw);
    ciphertext_size(raw);
    public_key(raw).ok();
    private_key(raw).ok();
    let _ = eval_values(
        "SM4_GCM_DECRYPT",
        &[
            Value::Bytes(raw.to_vec()),
            Value::Bytes(vec![0; 16]),
            Value::Bytes(vec![0; 12]),
        ],
    );
}
