//! A progressive signed-nibble code. The second plane represents the residual
//! of the first, so a row that survives the first bound reuses its partial dot.
use super::{f32_at_least, norm, quantize, signed, QueryBlock};
use crate::engine::vector::distance::dot_i8;

pub(super) const HEADER: usize = 9 * 4;

fn nibble(v: u8) -> i8 {
    (v as i8) << 4 >> 4
}

// Each group of 32 coordinates occupies 16 bytes. Low and high nibbles
// correspond to two consecutive query registers.
fn fit_plane(residual: &mut [f32], axes: &[f32], dst: &mut [u8]) -> (f32, f32) {
    let mut peak = 0.0f32;
    let mut energy = 0.0;
    for (&x, &axis) in residual.iter().zip(axes) {
        let y = x / axis;
        peak = peak.max(y.abs());
        energy += y * y;
    }
    let scale = peak.min(2.8 * (energy / axes.len() as f32).sqrt()) / 7.;
    let inv = if scale > 0. { scale.recip() } else { 0. };
    let mut error = 0.0;
    for ((block, factors), out) in residual
        .chunks_exact_mut(32)
        .zip(axes.chunks_exact(32))
        .zip(dst.chunks_exact_mut(16))
    {
        for j in 0..16 {
            let mut byte = 0;
            for (k, shift) in [(j, 0), (j + 16, 4)] {
                let v = block[k];
                let code = ((v / factors[k]) * inv).round_ties_even().clamp(-7., 7.) as i8;
                let rem = f64::from(v) - f64::from(code) * f64::from(scale) * f64::from(factors[k]);
                error += rem * rem;
                block[k] = rem as f32;
                byte |= ((code as u8) & 15) << shift;
            }
            out[j] = byte;
        }
    }
    (scale, f32_at_least(error.sqrt() * (1. + 1e-10)))
}

pub(super) fn encode(v: &mut [f32], axes: &[f32], record: &mut [u8]) {
    let alpha = std::mem::take(&mut v[0]);
    let split = axes.len();
    let tail1 = f32_at_least(norm(&v[split..]));
    let tail2 = std::mem::take(v.last_mut().unwrap());
    let (head, codes) = record.split_at_mut(HEADER);
    let (coarse, suffix) = codes.split_at_mut(split / 2);
    // Keep the trailing coordinates first in the second plane. The fine
    // prefix residual is needed only if the full coarse dot still qualifies.
    let (tail, fine) = suffix.split_at_mut(v.len() - split);
    let (a, e1) = fit_plane(&mut v[..split], axes, coarse);
    let (b, e2) = fit_plane(&mut v[..split], axes, fine);
    let (s, e3) = quantize(&v[split..], tail);
    for (field, x) in head
        .chunks_exact_mut(4)
        .zip([alpha, a, e1, tail1, s, e3, tail2, b, e2])
    {
        field.copy_from_slice(&x.to_le_bytes());
    }
}

#[inline]
fn dots<const N: usize>(q: &[i8], rows: [&[u8]; N]) -> [i32; N] {
    debug_assert_eq!(q.len() % 32, 0);
    assert!(rows.iter().all(|r| r.len() >= q.len() / 2));
    #[cfg(target_arch = "aarch64")]
    if std::arch::is_aarch64_feature_detected!("dotprod") {
        // SAFETY: input spans contain 32 query bytes and 16 packed row bytes
        // per iteration, and the processor supports signed byte dot products.
        return unsafe { neon(q, rows) };
    }
    let mut sums = [0; N];
    for (i, block) in q.chunks_exact(32).enumerate() {
        for (acc, r) in sums.iter_mut().zip(rows) {
            for j in 0..16 {
                let c = r[i * 16 + j];
                *acc += i32::from(block[j]) * i32::from(nibble(c))
                    + i32::from(block[j + 16]) * i32::from(nibble(c >> 4));
            }
        }
    }
    sums
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "dotprod")]
unsafe fn neon<const N: usize>(q: &[i8], rows: [&[u8]; N]) -> [i32; N] {
    use std::arch::aarch64::*;
    let mut acc = [vdupq_n_s32(0); N];
    for i in 0..q.len() / 32 {
        let a = vld1q_s8(q.as_ptr().add(i * 32));
        let b = vld1q_s8(q.as_ptr().add(i * 32 + 16));
        for (sum, r) in acc.iter_mut().zip(rows) {
            let bytes = vld1q_s8(r.as_ptr().add(i * 16).cast());
            // Both signed nibbles are multiplied by 16. Accumulating
            // them at this scale saves a sign-extension per register.
            let lo = vshlq_n_s8::<4>(bytes);
            let hi = vandq_s8(bytes, vdupq_n_s8(-16));
            std::arch::asm!(
                "sdot {sum:v}.4s, {a:v}.16b, {lo:v}.16b",
                "sdot {sum:v}.4s, {b:v}.16b, {hi:v}.16b",
                sum=inout(vreg) *sum,a=in(vreg) a,b=in(vreg) b,lo=in(vreg) lo,hi=in(vreg) hi,
                options(pure,nomem,nostack,preserves_flags));
        }
    }
    acc.map(|v| vaddvq_s32(v) >> 4)
}

#[inline]
fn field(header: &[u8; HEADER], i: usize) -> f64 {
    f64::from(f32::from_le_bytes(
        header[i * 4..i * 4 + 4].try_into().unwrap(),
    ))
}

pub(in crate::engine::vector) struct Query {
    alpha: f64,
    head: QueryBlock,
    tail: QueryBlock,
    slack: f64,
}
impl Query {
    pub(super) fn new(mut q: Vec<f32>, dim: usize, axes: &[f32]) -> Self {
        let alpha = f64::from(std::mem::take(&mut q[0]));
        let n = axes.len();
        let tail1 = norm(&q[n..]);
        let tail2 = f64::from(std::mem::take(q.last_mut().unwrap()));
        let weights: Vec<_> = q[..n].iter().zip(axes).map(|(x, a)| x * a).collect();
        let mut head = QueryBlock::new(&weights, tail1);
        let error = q
            .iter()
            .zip(axes)
            .zip(signed(&head.codes))
            .map(|((&x, &a), &c)| (f64::from(x) - f64::from(c) * head.scale / f64::from(a)).powi(2))
            .sum::<f64>()
            .sqrt();
        head.error = error * 1.00001;
        head.norm = norm(&q[..n]) + head.error;
        Self {
            alpha,
            head,
            tail: QueryBlock::new(&q[n..], tail2),
            slack: 1e-5 + 2. * (dim + 32) as f64 * f64::from(f32::EPSILON),
        }
    }

    #[inline]
    pub(super) fn bounds4(&self, rows: &[(&[u8], &[u8]); 4], threshold: f64) -> [(f64, f64); 4] {
        let h = &self.head;
        let t = &self.tail;
        let query = signed(&h.codes);
        let prefix = |i: usize| &rows[i].0[HEADER..];
        let rough = dots(query, [prefix(0), prefix(1), prefix(2), prefix(3)]);
        let mut result = [(0., 0.); 4];
        for i in 0..4 {
            let header: &[u8; HEADER] = rows[i].0[..HEADER].try_into().unwrap();
            let d = 1.
                - self.alpha * field(header, 0)
                - h.scale * f64::from(rough[i]) * field(header, 1);
            let row_tail = field(header, 3);
            let row_head = super::prefix_norm_bound(field(header, 0), row_tail);
            let common = self.slack + h.error * row_head;
            let rough_error = h.norm * field(header, 2);
            let span = common + rough_error + h.tail * row_tail;
            result[i] = if d - span > threshold {
                (d - span, d + span)
            } else {
                let (tail, fine) = rows[i].1.split_at(t.codes.len());
                let td = dot_i8(signed(&t.codes), signed(tail));
                let d = d - t.scale * f64::from(td) * field(header, 4);
                let common = common
                    + t.error * row_tail
                    + t.norm * field(header, 5)
                    + t.tail * field(header, 6);
                let span = common + rough_error;
                if d - span > threshold {
                    (d - span, d + span)
                } else {
                    let [fd] = dots(query, [fine]);
                    let d = d - h.scale * f64::from(fd) * field(header, 7);
                    let span = common + h.norm * field(header, 8);
                    (d - span, d + span)
                }
            };
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_dot_matches_unpacked_signed_coordinates() {
        for width in [32, 64, 224, 512] {
            let query: Vec<i8> = (0..width).map(|i| (37 * i + 13) as i8).collect();
            let rows: [Vec<i8>; 4] = std::array::from_fn(|r| {
                (0..width)
                    .map(|i| ((i * 3 + i / 16 + r) % 16) as i8 - 8)
                    .collect()
            });
            let packed = rows.each_ref().map(|row| {
                row.chunks_exact(32)
                    .flat_map(|chunk| {
                        (0..16).map(|i| (chunk[i] as u8 & 15) | ((chunk[16 + i] as u8) << 4))
                    })
                    .collect::<Vec<u8>>()
            });
            let expected = rows.each_ref().map(|row| {
                row.iter()
                    .zip(&query)
                    .map(|(&x, &q)| i32::from(x) * i32::from(q))
                    .sum::<i32>()
            });
            let packed = packed.each_ref().map(Vec::as_slice);
            assert_eq!(dots(&query, packed), expected);
            for i in 0..4 {
                assert_eq!(dots(&query, [packed[i]]), [expected[i]]);
            }
        }
    }
}
