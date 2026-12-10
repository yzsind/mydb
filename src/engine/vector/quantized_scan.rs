// Query-specific lookup bounds. Integer lookup sums are exact; the query
// records the worst-case table rounding error for canonical refinement.
#[derive(Debug)]
pub(super) struct ByteDot {
    dimension: usize,
    bits: usize,
    weights: Vec<i8>,
    outliers: Vec<(usize, f64)>,
    scale: f64,
    shift: f64,
    pub(super) error: f64,
}
impl ByteDot {
    /// Convert weight error back to reconstruction coordinates. Cauchy gives
    /// |sum(error[i] * y[i])| <= ||error|| * ||y||, using the stored row norm.
    pub(super) fn norm_bound(
        &self,
        weights: &[f64],
        low: &[f64],
        scale: &[f64],
    ) -> Option<(f64, f64)> {
        if weights.len() != self.dimension
            || low.len() != self.dimension
            || scale.len() != self.dimension
        {
            return None;
        }
        let (mut offset, mut norm) = (0., 0.);
        for i in 0..self.dimension {
            if self.outliers.iter().any(|&(j, _)| j == i) {
                continue;
            }
            let delta = weights[i] - self.scale * f64::from(self.coefficient(i));
            if scale[i] == 0. {
                if delta != 0. {
                    return None;
                } else {
                    continue;
                }
            }
            let error = delta / scale[i];
            offset -= error * low[i];
            norm += error * error;
        }
        let offset = offset - self.shift;
        let norm = norm.sqrt();
        (offset.is_finite() && norm.is_finite()).then_some((offset, norm))
    }
    pub(super) fn new(weights: &[f64], bits: usize) -> Option<Self> {
        if !(16..=1024).contains(&weights.len())
            || !matches!(bits, 4 | 8)
            || weights.iter().any(|x| !x.is_finite())
        {
            return None;
        }
        let dimension = weights.len();
        let levels = ((1usize << bits) - 1) as f64;
        let mut order: Vec<_> = (0..dimension).collect();
        // Only the eight possible outliers and their successor are needed.
        // Partition the remaining coordinates instead of sorting every query.
        let compare = |&a: &usize, &b: &usize| weights[b].abs().total_cmp(&weights[a].abs());
        order.select_nth_unstable_by(8, compare);
        order[..9].sort_unstable_by(compare);
        let mut mass = weights.iter().map(|w| w.abs()).sum::<f64>();
        let magnitude = mass * levels;
        let mut count = 0;
        // A few dominant coordinates need not set the rounding step of all
        // remaining weights. Their original f64 products are scored directly.
        while count < 8
            && count + 1 < dimension
            && weights[order[count]].abs() > 8. * mass / (dimension - count) as f64
        {
            mass -= weights[order[count]].abs();
            count += 1;
        }
        let maximum = weights[order[count]].abs();
        let scale = if maximum > 0. { maximum / 127. } else { 1. };
        if !scale.is_normal() || !magnitude.is_finite() {
            return None;
        }
        let mut quantized = vec![0i8; dimension.next_multiple_of(32)];
        let outliers: Vec<_> = order[..count].iter().map(|&i| (i, weights[i])).collect();
        for (dst, &w) in quantized.iter_mut().zip(weights) {
            *dst = (w / scale).round().clamp(-127., 127.) as i8;
        }
        for &(i, _) in &outliers {
            quantized[i] = 0;
        }
        let (mut shift, mut error) = (0., 0.);
        for (i, &w) in weights.iter().enumerate() {
            if outliers.iter().any(|&(j, _)| j == i) {
                continue;
            }
            let delta = w - scale * f64::from(quantized[i]);
            shift += delta;
            error += delta.abs();
        }
        if bits == 4 {
            for block in quantized.chunks_exact_mut(32) {
                let original: [i8; 32] = block.try_into().unwrap();
                for i in 0..16 {
                    block[i] = original[2 * i];
                    block[i + 16] = original[2 * i + 1];
                }
            }
        }
        Some(Self {
            dimension,
            bits,
            weights: quantized,
            outliers,
            scale,
            shift: levels * 0.5 * shift,
            error: levels * 0.5 * error + 1e-12 * magnitude,
        })
    }
    fn coefficient(&self, i: usize) -> i8 {
        self.weights[if self.bits == 4 {
            i / 32 * 32 + (i % 32) / 2 + (i % 2) * 16
        } else {
            i
        }]
    }
    fn code(&self, row: &[u8], i: usize) -> u8 {
        if self.bits == 4 {
            (row[i / 2] >> ((i % 2) * 4)) & 15
        } else {
            row[i]
        }
    }
    pub(super) fn dots(&self, rows: [&[u8]; 16]) -> [f64; 16] {
        let bytes = if self.bits == 4 {
            self.dimension.div_ceil(2)
        } else {
            self.dimension
        };
        assert!(rows.iter().all(|r| r.len() >= bytes));
        #[cfg(target_arch = "aarch64")]
        let integers = if std::arch::is_aarch64_feature_detected!("dotprod") {
            // SAFETY: dispatch proves the required features and all rows are
            // bounded above. Each helper keeps sixteen accumulators in registers.
            unsafe {
                if self.bits == 8 && std::arch::is_aarch64_feature_detected!("i8mm") {
                    self.dots16_i8mm(rows)
                } else {
                    self.dots16_neon(rows)
                }
            }
        } else {
            self.dots16_scalar(rows)
        };
        #[cfg(target_arch = "x86_64")]
        let integers = if self.dimension >= 64
            && std::is_x86_feature_detected!("avx512f")
            && std::is_x86_feature_detected!("avx512vnni")
            && std::is_x86_feature_detected!("avx512vl")
            && std::is_x86_feature_detected!("avx512bw")
        {
            // SAFETY: dispatch checks the ISA; complete rows were checked above.
            unsafe { self.dots16_vnni(rows) }
        } else if (self.bits == 8 || self.dimension >= 32) && std::is_x86_feature_detected!("avx2")
        {
            unsafe { self.dots16_avx2(rows) }
        } else {
            self.dots16_scalar(rows)
        };
        #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
        let integers = self.dots16_scalar(rows);
        let mut out = integers.map(|n| self.shift + self.scale * f64::from(n));
        for &(i, w) in &self.outliers {
            for (value, row) in out.iter_mut().zip(rows) {
                // SAFETY: construction only records coordinates below dimension;
                // dots checked each complete code before entering this loop.
                let code = unsafe {
                    if self.bits == 4 {
                        (*row.as_ptr().add(i / 2) >> ((i % 2) * 4)) & 15
                    } else {
                        *row.as_ptr().add(i)
                    }
                };
                *value += w * f64::from(code);
            }
        }
        out
    }
    fn dots16_scalar(&self, rows: [&[u8]; 16]) -> [i32; 16] {
        let mut out = [0; 16];
        for start in (0..16).step_by(4) {
            let group = std::array::from_fn(|j| rows[start + j]);
            out[start..start + 4].copy_from_slice(&self.dots_scalar(group));
        }
        out
    }
    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512vnni")]
    unsafe fn dots16_vnni(&self, rows: [&[u8]; 16]) -> [i32; 16] {
        use std::arch::x86_64::*;
        let mut i = 0;
        let mut out;
        if self.bits == 8 {
            let mut sums = [_mm512_setzero_si512(); 16];
            while i + 64 <= self.dimension {
                let weights = _mm512_loadu_si512(self.weights.as_ptr().add(i).cast());
                for j in 0..16 {
                    let code = _mm512_loadu_si512(rows[j].as_ptr().add(i).cast());
                    sums[j] = _mm512_dpbusd_epi32(sums[j], code, weights);
                }
                i += 64;
            }
            out = sums.map(|sum| _mm512_reduce_add_epi32(sum));
        } else {
            out = [0; 16];
            let mut sums = [_mm256_setzero_si256(); 16];
            while i + 32 <= self.dimension {
                let weights = _mm256_loadu_si256(self.weights.as_ptr().add(i).cast());
                for j in 0..16 {
                    let packed = _mm_loadu_si128(rows[j].as_ptr().add(i / 2).cast());
                    let lo = _mm_and_si128(packed, _mm_set1_epi8(15));
                    let hi = _mm_and_si128(_mm_srli_epi16::<4>(packed), _mm_set1_epi8(15));
                    let code = _mm256_set_m128i(hi, lo);
                    sums[j] = _mm256_dpbusd_epi32(sums[j], code, weights);
                }
                i += 32;
            }
            for j in 0..16 {
                let sum = _mm_add_epi32(
                    _mm256_castsi256_si128(sums[j]),
                    _mm256_extracti128_si256::<1>(sums[j]),
                );
                let sum = _mm_hadd_epi32(sum, sum);
                out[j] = _mm_cvtsi128_si32(_mm_hadd_epi32(sum, sum));
            }
        }
        // At most 1024 * 255 * 127 fits i32, including all partial sums.
        for j in 0..16 {
            for p in i..self.dimension {
                out[j] += i32::from(self.code(rows[j], p)) * i32::from(self.coefficient(p));
            }
        }
        out
    }
    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx2")]
    unsafe fn dots16_avx2(&self, rows: [&[u8]; 16]) -> [i32; 16] {
        use std::arch::x86_64::*;
        let mut out = [0; 16];
        for start in (0..16).step_by(4) {
            let mut sums = [_mm256_setzero_si256(); 4];
            let mut i = 0;
            let width = if self.bits == 4 { 32 } else { 16 };
            while i + width <= self.dimension {
                if self.bits == 4 {
                    let weights = _mm256_loadu_si256(self.weights.as_ptr().add(i).cast());
                    for j in 0..4 {
                        let packed = _mm_loadu_si128(rows[start + j].as_ptr().add(i / 2).cast());
                        let lo = _mm_and_si128(packed, _mm_set1_epi8(15));
                        let hi = _mm_and_si128(_mm_srli_epi16::<4>(packed), _mm_set1_epi8(15));
                        let pairs = _mm256_maddubs_epi16(_mm256_set_m128i(hi, lo), weights);
                        // Nibbles keep the saturating intermediate within +/-3810.
                        sums[j] = _mm256_add_epi32(
                            sums[j],
                            _mm256_madd_epi16(pairs, _mm256_set1_epi16(1)),
                        );
                    }
                } else {
                    let weights =
                        _mm256_cvtepi8_epi16(_mm_loadu_si128(self.weights.as_ptr().add(i).cast()));
                    for j in 0..4 {
                        // Widen u8 before multiplying: maddubs would saturate on SQ8.
                        let code = _mm256_cvtepu8_epi16(_mm_loadu_si128(
                            rows[start + j].as_ptr().add(i).cast(),
                        ));
                        sums[j] = _mm256_add_epi32(sums[j], _mm256_madd_epi16(code, weights));
                    }
                }
                i += width;
            }
            for j in 0..4 {
                let sum = _mm_add_epi32(
                    _mm256_castsi256_si128(sums[j]),
                    _mm256_extracti128_si256::<1>(sums[j]),
                );
                let sum = _mm_hadd_epi32(sum, sum);
                out[start + j] = _mm_cvtsi128_si32(_mm_hadd_epi32(sum, sum));
                for p in i..self.dimension {
                    out[start + j] +=
                        i32::from(self.code(rows[start + j], p)) * i32::from(self.coefficient(p));
                }
            }
        }
        out
    }
    #[cfg(target_arch = "aarch64")]
    #[inline(always)]
    unsafe fn dots16_impl<const MIXED: bool>(&self, rows: [&[u8]; 16]) -> [i32; 16] {
        use std::arch::aarch64::*;
        let mut sums = [vdupq_n_s32(0); 16];
        let mut i = 0;
        macro_rules! lanes {
            ($body:ident) => {
                $body!(0);
                $body!(1);
                $body!(2);
                $body!(3);
                $body!(4);
                $body!(5);
                $body!(6);
                $body!(7);
                $body!(8);
                $body!(9);
                $body!(10);
                $body!(11);
                $body!(12);
                $body!(13);
                $body!(14);
                $body!(15);
            };
        }
        if self.bits == 4 {
            while i + 32 <= self.dimension {
                let a = vld1q_s8(self.weights.as_ptr().add(i));
                let b = vld1q_s8(self.weights.as_ptr().add(i + 16));
                macro_rules! lane {($j:literal)=>{{
                    let code=vld1q_u8(rows[$j].as_ptr().add(i/2));
                    let lo=vandq_u8(code,vdupq_n_u8(15));let hi=vshrq_n_u8::<4>(code);
                    std::arch::asm!("sdot {sum:v}.4s, {lo:v}.16b, {a:v}.16b","sdot {sum:v}.4s, {hi:v}.16b, {b:v}.16b",
                        sum=inout(vreg) sums[$j],lo=in(vreg) lo,hi=in(vreg) hi,a=in(vreg) a,b=in(vreg) b,options(nomem,nostack,preserves_flags));
                }}}
                lanes!(lane);
                i += 32;
            }
        } else {
            while i + 16 <= self.dimension {
                let w = vld1q_s8(self.weights.as_ptr().add(i));
                macro_rules! lane {($j:literal)=>{{
                    let code=vld1q_u8(rows[$j].as_ptr().add(i));
                    if MIXED {
                        std::arch::asm!("usdot {sum:v}.4s, {code:v}.16b, {w:v}.16b",sum=inout(vreg) sums[$j],code=in(vreg) code,w=in(vreg) w,options(nomem,nostack,preserves_flags));
                    } else {
                        let code=veorq_u8(code,vdupq_n_u8(128));
                        std::arch::asm!("sdot {sum:v}.4s, {code:v}.16b, {w:v}.16b",sum=inout(vreg) sums[$j],code=in(vreg) code,w=in(vreg) w,options(nomem,nostack,preserves_flags));
                    }
                }}}
                lanes!(lane);
                i += 16;
            }
        }
        let bias = if self.bits == 8 && !MIXED {
            128 * self.weights[..i].iter().map(|&w| i32::from(w)).sum::<i32>()
        } else {
            0
        };
        std::array::from_fn(|j| {
            vaddvq_s32(sums[j])
                + bias
                + (i..self.dimension)
                    .map(|p| i32::from(self.code(rows[j], p)) * i32::from(self.coefficient(p)))
                    .sum::<i32>()
        })
    }
    #[cfg(target_arch = "aarch64")]
    #[target_feature(enable = "i8mm,dotprod")]
    unsafe fn dots16_i8mm(&self, rows: [&[u8]; 16]) -> [i32; 16] {
        self.dots16_impl::<true>(rows)
    }
    #[cfg(target_arch = "aarch64")]
    #[target_feature(enable = "dotprod")]
    unsafe fn dots16_neon(&self, rows: [&[u8]; 16]) -> [i32; 16] {
        self.dots16_impl::<false>(rows)
    }
    fn dots_scalar(&self, rows: [&[u8]; 4]) -> [i32; 4] {
        rows.map(|row| {
            (0..self.dimension)
                .map(|i| i32::from(self.code(row, i)) * i32::from(self.coefficient(i)))
                .sum()
        })
    }
    #[cfg(all(test, target_arch = "aarch64"))]
    #[target_feature(enable = "i8mm,dotprod")]
    unsafe fn dots_i8mm(&self, rows: [&[u8]; 4]) -> [i32; 4] {
        use std::arch::aarch64::*;
        debug_assert_eq!(self.bits, 8);
        let mut sums = [vdupq_n_s32(0); 4];
        let mut i = 0;
        while i + 16 <= self.dimension {
            let w = vld1q_s8(self.weights.as_ptr().add(i));
            for j in 0..4 {
                let row = vld1q_u8(rows[j].as_ptr().add(i));
                std::arch::asm!("usdot {sum:v}.4s, {row:v}.16b, {w:v}.16b",
                    sum=inout(vreg) sums[j],row=in(vreg) row,w=in(vreg) w,
                    options(nomem,nostack,preserves_flags));
            }
            i += 16;
        }
        std::array::from_fn(|j| {
            vaddvq_s32(sums[j])
                + (i..self.dimension)
                    .map(|p| i32::from(rows[j][p]) * i32::from(self.coefficient(p)))
                    .sum::<i32>()
        })
    }
    #[cfg(all(test, target_arch = "aarch64"))]
    #[target_feature(enable = "dotprod")]
    unsafe fn dots_neon(&self, rows: [&[u8]; 4]) -> [i32; 4] {
        use std::arch::aarch64::*;
        let mut sums = [vdupq_n_s32(0); 4];
        let mut i = 0;
        if self.bits == 4 {
            while i + 32 <= self.dimension {
                let a = vld1q_s8(self.weights.as_ptr().add(i));
                let b = vld1q_s8(self.weights.as_ptr().add(i + 16));
                for j in 0..4 {
                    let packed = vld1q_u8(rows[j].as_ptr().add(i / 2));
                    let lo = vreinterpretq_s8_u8(vandq_u8(packed, vdupq_n_u8(15)));
                    let hi = vreinterpretq_s8_u8(vshrq_n_u8::<4>(packed));
                    std::arch::asm!(
                        "sdot {sum:v}.4s, {lo:v}.16b, {a:v}.16b",
                        "sdot {sum:v}.4s, {hi:v}.16b, {b:v}.16b",
                        sum=inout(vreg) sums[j],lo=in(vreg) lo,hi=in(vreg) hi,
                        a=in(vreg) a,b=in(vreg) b,options(nomem,nostack,preserves_flags),
                    );
                }
                i += 32;
            }
        } else {
            while i + 16 <= self.dimension {
                let w = vld1q_s8(self.weights.as_ptr().add(i));
                for j in 0..4 {
                    let row = vreinterpretq_s8_u8(veorq_u8(
                        vld1q_u8(rows[j].as_ptr().add(i)),
                        vdupq_n_u8(128),
                    ));
                    std::arch::asm!("sdot {sum:v}.4s, {row:v}.16b, {w:v}.16b",
                        sum=inout(vreg) sums[j],row=in(vreg) row,w=in(vreg) w,
                        options(nomem,nostack,preserves_flags));
                }
                i += 16;
            }
        }
        let bias = if self.bits == 8 {
            128 * self.weights[..i].iter().map(|&w| i32::from(w)).sum::<i32>()
        } else {
            0
        };
        std::array::from_fn(|j| {
            vaddvq_s32(sums[j])
                + bias
                + (i..self.dimension)
                    .map(|p| i32::from(self.code(rows[j], p)) * i32::from(self.coefficient(p)))
                    .sum::<i32>()
        })
    }
}

/// Transpose a checked tile, padding only the final short code fragment.
#[cfg(target_arch = "x86_64")]
#[inline(always)]
unsafe fn transpose16(
    rows: [&[u8]; 16],
    offset: usize,
    count: usize,
) -> [std::arch::x86_64::__m128i; 16] {
    use std::arch::x86_64::*;
    let mut cols: [__m128i; 16] = if count == 16 {
        std::array::from_fn(|j| _mm_loadu_si128(rows[j].as_ptr().add(offset).cast()))
    } else {
        let mut tail = [[0u8; 16]; 16];
        for (dst, row) in tail.iter_mut().zip(rows) {
            dst[..count].copy_from_slice(&row[offset..offset + count]);
        }
        std::array::from_fn(|j| _mm_loadu_si128(tail[j].as_ptr().cast()))
    };
    macro_rules! stage {
        ($stride:expr, $lo:ident, $hi:ident) => {
            for base in (0..16).step_by(2 * $stride) {
                for i in 0..$stride {
                    let a = cols[base + i];
                    let b = cols[base + i + $stride];
                    cols[base + i] = $lo(a, b);
                    cols[base + i + $stride] = $hi(a, b);
                }
            }
        };
    }
    stage!(1, _mm_unpacklo_epi8, _mm_unpackhi_epi8);
    stage!(2, _mm_unpacklo_epi16, _mm_unpackhi_epi16);
    stage!(4, _mm_unpacklo_epi32, _mm_unpackhi_epi32);
    stage!(8, _mm_unpacklo_epi64, _mm_unpackhi_epi64);
    // The unpack butterfly leaves column indices bit-reversed.
    std::array::from_fn(|j| cols[(j as u8).reverse_bits() as usize >> 4])
}

#[derive(Debug)]
pub(super) struct FastLut {
    blocks: usize,
    bits: usize,
    table: Vec<u8>,
    weights: Vec<u16>,
    base: f64,
    step: f64,
    pub(super) error: f64,
}
impl FastLut {
    pub(super) fn new(
        blocks: usize,
        bits: usize,
        value: impl Fn(usize, usize) -> f64,
    ) -> Option<Self> {
        if blocks == 0 || blocks > 1024 || !matches!(bits, 4 | 8) {
            return None;
        }
        let levels = 1usize << bits;
        let mut lows = Vec::with_capacity(blocks);
        let mut spans = vec![0f64; blocks.div_ceil(4)];
        let (mut span, mut magnitude) = (0f64, 0f64);
        for b in 0..blocks {
            let (mut lo, mut hi) = (f64::INFINITY, f64::NEG_INFINITY);
            for c in 0..levels {
                let v = value(b, c);
                if !v.is_finite() {
                    return None;
                }
                lo = lo.min(v);
                hi = hi.max(v);
            }
            lows.push(lo);
            span = span.max(hi - lo);
            spans[b / 4] = spans[b / 4].max(hi - lo);
            magnitude += lo.abs() + hi.abs();
        }
        let step = span / (255. * 256.);
        if !step.is_finite() || (span > 0. && !step.is_normal()) {
            return None;
        }
        let mut table = Vec::with_capacity(blocks * levels);
        let weights: Vec<u16> = spans
            .iter()
            .map(|&span| {
                let mut weight = 1u16;
                while weight < 256 && span > step * 255. * f64::from(weight) {
                    weight *= 2;
                }
                weight
            })
            .collect();
        let mut error = 0.;
        for (b, &lo) in lows.iter().enumerate() {
            let local_step = step * f64::from(weights[b / 4]);
            let inverse = if local_step > 0. { 1. / local_step } else { 0. };
            error += 0.5 * local_step;
            for c in 0..levels {
                table.push(if local_step > 0. {
                    ((value(b, c) - lo) * inverse).round().clamp(0., 255.) as u8
                } else {
                    0
                });
            }
        }
        Some(Self {
            blocks,
            bits,
            table,
            weights,
            base: lows.iter().sum(),
            step,
            error: error + 1e-11 * magnitude.max(f64::MIN_POSITIVE),
        })
    }
    pub(super) fn dots(&self, rows: [&[u8]; 16]) -> [f64; 16] {
        let bytes = if self.bits == 4 {
            self.blocks.div_ceil(2)
        } else {
            self.blocks
        };
        assert!(rows.iter().all(|r| r.len() >= bytes));
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        // SAFETY: NEON is baseline on aarch64; every row was checked above.
        // The transpose bounds its full loads and pads the final short tile.
        let sums = unsafe {
            if self.bits == 4 {
                self.sums_neon::<4>(rows)
            } else {
                self.sums_neon::<8>(rows)
            }
        };
        #[cfg(target_arch = "x86_64")]
        let sums = if bytes >= 16
            && std::is_x86_feature_detected!("avx512f")
            && std::is_x86_feature_detected!("avx512bw")
            && std::is_x86_feature_detected!("avx512vbmi")
        {
            // SAFETY: the ISA and complete row lengths were checked above.
            unsafe {
                if self.bits == 4 {
                    self.sums_nibbles_vbmi(rows)
                } else {
                    self.sums_vbmi(rows)
                }
            }
        } else if bytes >= 16 && std::is_x86_feature_detected!("avx2") {
            // SAFETY: complete codes are checked above; short tiles are padded.
            unsafe { self.sums_avx2(rows) }
        } else {
            self.sums_scalar(rows)
        };
        #[cfg(not(any(
            all(target_arch = "aarch64", target_endian = "little"),
            target_arch = "x86_64"
        )))]
        let sums = self.sums_scalar(rows);
        sums.map(|n| self.base + self.step * f64::from(n))
    }
    #[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
    fn sums_scalar(&self, rows: [&[u8]; 16]) -> [u32; 16] {
        std::array::from_fn(|r| {
            (0..self.blocks)
                .map(|b| {
                    let c = if self.bits == 4 {
                        usize::from((rows[r][b / 2] >> ((b % 2) * 4)) & 15)
                    } else {
                        usize::from(rows[r][b])
                    };
                    u32::from(self.table[(b << self.bits) + c]) * u32::from(self.weights[b / 4])
                })
                .sum()
        })
    }
    /// Four adjacent 4-bit lookup tables fit in one 64-byte register and
    /// share one weight. Keep one u32 accumulator per row.
    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx512f,avx512bw,avx512vbmi")]
    unsafe fn sums_nibbles_vbmi(&self, rows: [&[u8]; 16]) -> [u32; 16] {
        use std::arch::x86_64::*;
        let mut total = _mm512_setzero_si512();
        let bytes = self.blocks.div_ceil(2);
        for offset in (0..bytes).step_by(16) {
            let count = (bytes - offset).min(16);
            let columns = transpose16(rows, offset, count);
            for j in (0..count).step_by(2) {
                let a = columns[j];
                let b = columns[j + 1];
                let pairs = _mm256_set_m128i(_mm_unpackhi_epi8(a, b), _mm_unpacklo_epi8(a, b));
                let pairs = _mm512_cvtepu16_epi32(pairs);
                let spaced = _mm512_and_si512(
                    _mm512_or_si512(pairs, _mm512_slli_epi32::<8>(pairs)),
                    _mm512_set1_epi32(0x00ff00ff),
                );
                let nibbles = _mm512_and_si512(
                    _mm512_or_si512(spaced, _mm512_slli_epi32::<4>(spaced)),
                    _mm512_set1_epi32(0x0f0f0f0f),
                );
                let block = 2 * (offset + j);
                let table = self.table.as_ptr().add(block * 16);
                let remaining = self.blocks - block;
                let tables = if remaining >= 4 {
                    _mm512_loadu_si512(table.cast())
                } else {
                    // Zero the missing tables, including an unused high nibble.
                    _mm512_maskz_loadu_epi8((1u64 << (remaining * 16)) - 1, table.cast())
                };
                let indices = _mm512_or_si512(nibbles, _mm512_set1_epi32(0x30201000));
                let values = _mm512_permutexvar_epi8(indices, tables);
                // Each pair is at most 510, so maddubs cannot saturate.
                let sums = _mm512_maddubs_epi16(values, _mm512_set1_epi8(1));
                let weight = self.weights[block / 4] as i16;
                total = _mm512_add_epi32(total, _mm512_madd_epi16(sums, _mm512_set1_epi16(weight)));
            }
        }
        let mut out = [0u32; 16];
        _mm512_storeu_si512(out.as_mut_ptr().cast(), total);
        out
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx512f,avx512bw,avx512vbmi")]
    unsafe fn sums_vbmi(&self, rows: [&[u8]; 16]) -> [u32; 16] {
        use std::arch::x86_64::*;
        debug_assert_eq!(self.bits, 8);
        let mut total = _mm512_setzero_si512();
        for offset in (0..self.blocks).step_by(16) {
            let count = (self.blocks - offset).min(16);
            let cols = transpose16(rows, offset, count);
            for (j, column) in cols.into_iter().take(count).enumerate() {
                let b = offset + j;
                let table = self.table.as_ptr().add(b * 256);
                let index = _mm512_zextsi128_si512(column);
                // Two register lookups cover 256 bytes. Bit seven selects the
                // half; permutex2var uses only the low seven index bits.
                let low = _mm512_permutex2var_epi8(
                    _mm512_loadu_si512(table.cast()),
                    index,
                    _mm512_loadu_si512(table.add(64).cast()),
                );
                let high = _mm512_permutex2var_epi8(
                    _mm512_loadu_si512(table.add(128).cast()),
                    index,
                    _mm512_loadu_si512(table.add(192).cast()),
                );
                let found = _mm512_mask_blend_epi8(_mm512_movepi8_mask(index), low, high);
                let values = _mm512_cvtepu8_epi32(_mm512_castsi512_si128(found));
                total = _mm512_add_epi32(
                    total,
                    _mm512_mullo_epi32(values, _mm512_set1_epi32(i32::from(self.weights[b / 4]))),
                );
            }
        }
        let mut out = [0; 16];
        _mm512_storeu_si512(out.as_mut_ptr().cast(), total);
        out
    }
    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx2")]
    unsafe fn sums_avx2(&self, rows: [&[u8]; 16]) -> [u32; 16] {
        use std::arch::x86_64::*;
        let bytes = if self.bits == 4 {
            self.blocks.div_ceil(2)
        } else {
            self.blocks
        };
        let mut totals = [_mm256_setzero_si256(); 2];
        for offset in (0..bytes).step_by(16) {
            let count = (bytes - offset).min(16);
            let cols = transpose16(rows, offset, count);
            for j in 0..count {
                let column = cols[j];
                for half in 0..if self.bits == 4 { 2 } else { 1 } {
                    let b = (offset + j) * if self.bits == 4 { 2 } else { 1 } + half;
                    if b >= self.blocks {
                        break;
                    }
                    let table = self.table.as_ptr().add(b << self.bits);
                    let indices = if self.bits == 4 {
                        _mm_and_si128(
                            if half == 0 {
                                column
                            } else {
                                _mm_srli_epi16::<4>(column)
                            },
                            _mm_set1_epi8(15),
                        )
                    } else {
                        column
                    };
                    let found = if self.bits == 4 {
                        _mm_shuffle_epi8(_mm_loadu_si128(table.cast()), indices)
                    } else {
                        indices
                    };
                    for (group, total) in totals.iter_mut().enumerate() {
                        let mut values = _mm256_cvtepu8_epi32(if group == 0 {
                            found
                        } else {
                            _mm_srli_si128::<8>(found)
                        });
                        if self.bits == 8 {
                            // Gather an aligned four-byte group inside this 256-byte
                            // table, then select its requested byte. Never overread
                            // the final table, even for code 255.
                            let packed = _mm256_i32gather_epi32::<1>(
                                table.cast(),
                                _mm256_and_si256(values, _mm256_set1_epi32(-4)),
                            );
                            let shift = _mm256_slli_epi32::<3>(_mm256_and_si256(
                                values,
                                _mm256_set1_epi32(3),
                            ));
                            values = _mm256_and_si256(
                                _mm256_srlv_epi32(packed, shift),
                                _mm256_set1_epi32(255),
                            );
                        }
                        *total = _mm256_add_epi32(
                            *total,
                            _mm256_mullo_epi32(
                                values,
                                _mm256_set1_epi32(i32::from(self.weights[b / 4])),
                            ),
                        );
                    }
                }
            }
        }
        let mut out = [0; 16];
        for (i, total) in totals.into_iter().enumerate() {
            _mm256_storeu_si256(out.as_mut_ptr().add(i * 8).cast(), total);
        }
        out
    }
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    unsafe fn sums_neon<const BITS: usize>(&self, rows: [&[u8]; 16]) -> [u32; 16] {
        use std::arch::aarch64::*;
        let bytes = if BITS == 4 {
            self.blocks.div_ceil(2)
        } else {
            self.blocks
        };
        debug_assert!(rows.iter().all(|r| r.len() >= bytes));
        let mut totals = [vdupq_n_u32(0); 4];
        let mut lo = vdupq_n_u16(0);
        let mut hi = lo;
        let mut pending = 0;
        for offset in (0..bytes).step_by(16) {
            let count = (bytes - offset).min(16);
            let mut cols: [uint8x16_t; 16] = if count == 16 {
                std::array::from_fn(|j| vld1q_u8(rows[j].as_ptr().add(offset)))
            } else {
                let mut tail = [[0u8; 16]; 16];
                for (dst, row) in tail.iter_mut().zip(rows) {
                    dst[..count].copy_from_slice(&row[offset..offset + count]);
                }
                std::array::from_fn(|j| vld1q_u8(tail[j].as_ptr()))
            };
            // Four butterfly stages transpose 16 independent rows into the
            // sixteen byte columns consumed by parallel table lookups.
            macro_rules! stage {
                ($cast:ident,$back:ident,$first:ident,$second:ident; $(($i:literal,$j:literal)),*) => {$({
                    let a=$cast(cols[$i]);let b=$cast(cols[$j]);
                    cols[$i]=$back($first(a,b));cols[$j]=$back($second(a,b));
                })*};
            }
            use std::convert::identity;
            stage!(identity,identity,vtrn1q_u8,vtrn2q_u8;(0,1),(2,3),(4,5),(6,7),(8,9),(10,11),(12,13),(14,15));
            stage!(vreinterpretq_u16_u8,vreinterpretq_u8_u16,vtrn1q_u16,vtrn2q_u16;(0,2),(1,3),(4,6),(5,7),(8,10),(9,11),(12,14),(13,15));
            stage!(vreinterpretq_u32_u8,vreinterpretq_u8_u32,vtrn1q_u32,vtrn2q_u32;(0,4),(1,5),(2,6),(3,7),(8,12),(9,13),(10,14),(11,15));
            stage!(vreinterpretq_u64_u8,vreinterpretq_u8_u64,vtrn1q_u64,vtrn2q_u64;(0,8),(1,9),(2,10),(3,11),(4,12),(5,13),(6,14),(7,15));
            for (j, &column) in cols[..count].iter().enumerate() {
                let block = (offset + j) * if BITS == 4 { 2 } else { 1 };
                for half in 0..if BITS == 4 { 2 } else { 1 } {
                    let b = block + half;
                    if b >= self.blocks {
                        break;
                    }
                    let table = self.table.as_ptr().add(b << BITS);
                    let indices = if BITS == 4 {
                        vandq_u8(
                            if half == 0 {
                                column
                            } else {
                                vshrq_n_u8::<4>(column)
                            },
                            vdupq_n_u8(15),
                        )
                    } else {
                        column
                    };
                    let found = if BITS == 4 {
                        vqtbl1q_u8(vld1q_u8(table), indices)
                    } else {
                        let load = |n: usize| {
                            uint8x16x4_t(
                                vld1q_u8(table.add(n)),
                                vld1q_u8(table.add(n + 16)),
                                vld1q_u8(table.add(n + 32)),
                                vld1q_u8(table.add(n + 48)),
                            )
                        };
                        vorrq_u8(
                            vorrq_u8(
                                vqtbl4q_u8(load(0), indices),
                                vqtbl4q_u8(load(64), vsubq_u8(indices, vdupq_n_u8(64))),
                            ),
                            vorrq_u8(
                                vqtbl4q_u8(load(128), vsubq_u8(indices, vdupq_n_u8(128))),
                                vqtbl4q_u8(load(192), vsubq_u8(indices, vdupq_n_u8(192))),
                            ),
                        )
                    };
                    lo = vaddw_u8(lo, vget_low_u8(found));
                    hi = vaddw_high_u8(hi, found);
                    pending += 1;
                    if pending == 4 {
                        let weight = self.weights[b / 4];
                        totals[0] = vmlal_n_u16(totals[0], vget_low_u16(lo), weight);
                        totals[1] = vmlal_high_n_u16(totals[1], lo, weight);
                        totals[2] = vmlal_n_u16(totals[2], vget_low_u16(hi), weight);
                        totals[3] = vmlal_high_n_u16(totals[3], hi, weight);
                        lo = vdupq_n_u16(0);
                        hi = lo;
                        pending = 0;
                    }
                }
            }
        }
        let weight = *self.weights.last().unwrap();
        totals[0] = vmlal_n_u16(totals[0], vget_low_u16(lo), weight);
        totals[1] = vmlal_high_n_u16(totals[1], lo, weight);
        totals[2] = vmlal_n_u16(totals[2], vget_low_u16(hi), weight);
        totals[3] = vmlal_high_n_u16(totals[3], hi, weight);
        let mut out = [0; 16];
        for (i, total) in totals.into_iter().enumerate() {
            vst1q_u32(out.as_mut_ptr().add(i * 4), total);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn byte_dot_extreme_unsigned_codes_do_not_saturate_signed_products() {
        for bits in [4, 8] {
            for dimension in [16usize, 33, 64, 65, 768, 1024] {
                for sign in [-1., 1.] {
                    let dot = ByteDot::new(&vec![sign; dimension], bits).unwrap();
                    let bytes = if bits == 4 {
                        dimension.div_ceil(2)
                    } else {
                        dimension
                    };
                    let data = vec![255; bytes];
                    let rows = [data.as_slice(); 16];
                    let want =
                        [dimension as i32 * 127 * if bits == 4 { 15 } else { 255 } * sign as i32;
                            16];
                    assert_eq!(dot.dots16_scalar(rows), want);
                    #[cfg(target_arch = "x86_64")]
                    {
                        if std::is_x86_feature_detected!("avx2") {
                            assert_eq!(unsafe { dot.dots16_avx2(rows) }, want);
                        }
                        if std::is_x86_feature_detected!("avx512vnni")
                            && std::is_x86_feature_detected!("avx512vl")
                            && std::is_x86_feature_detected!("avx512bw")
                        {
                            assert_eq!(unsafe { dot.dots16_vnni(rows) }, want);
                        }
                    }
                    let exact = sign * dimension as f64 * if bits == 4 { 15. } else { 255. };
                    assert!(dot
                        .dots(rows)
                        .iter()
                        .all(|&got| (got - exact).abs() <= dot.error));
                }
            }
        }
    }
    #[test]
    fn byte_dot_matches_integer_oracle_and_bounds_weight_rounding() {
        for bits in [4, 8] {
            for dimension in [
                16usize, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 768, 769, 1024,
            ] {
                let bytes = if bits == 4 {
                    dimension.div_ceil(2)
                } else {
                    dimension
                };
                let data: Vec<Vec<u8>> = (0..16)
                    .map(|r| (0..bytes + 1).map(|j| (r * 31 + j * 113) as u8).collect())
                    .collect();
                let rows = std::array::from_fn(|r| &data[r][1..]);
                for magnitude in [0., 1e-80, 1., 1e80] {
                    let weights: Vec<_> = (0..dimension)
                        .map(|j| {
                            let base = ((j * 79 % 127) as f64 - 63.) * magnitude;
                            if j % 97 == 0 {
                                base * 10000.
                            } else {
                                base
                            }
                        })
                        .collect();
                    let dot = ByteDot::new(&weights, bits).unwrap();
                    assert!(dot.outliers.len() <= 8);
                    #[cfg(target_arch = "x86_64")]
                    {
                        let want = dot.dots16_scalar(rows);
                        if std::is_x86_feature_detected!("avx2") {
                            assert_eq!(unsafe { dot.dots16_avx2(rows) }, want);
                        }
                        if std::is_x86_feature_detected!("avx512vnni")
                            && std::is_x86_feature_detected!("avx512vl")
                            && std::is_x86_feature_detected!("avx512bw")
                        {
                            assert_eq!(unsafe { dot.dots16_vnni(rows) }, want);
                        }
                    }
                    #[cfg(target_arch = "aarch64")]
                    if std::arch::is_aarch64_feature_detected!("dotprod") {
                        assert_eq!(unsafe { dot.dots16_neon(rows) }, dot.dots16_scalar(rows));
                        if bits == 8 && std::arch::is_aarch64_feature_detected!("i8mm") {
                            assert_eq!(unsafe { dot.dots16_i8mm(rows) }, dot.dots16_scalar(rows));
                        }
                    }
                    let got = dot.dots(rows);
                    let low: Vec<_> = (0..dimension).map(|j| (j % 7) as f64 * 0.1 - 0.3).collect();
                    let scales: Vec<_> = (0..dimension)
                        .map(|j| 0.1 + (j % 11) as f64 * 0.03)
                        .collect();
                    let (offset, residual) = dot.norm_bound(&weights, &low, &scales).unwrap();
                    for start in (0..16).step_by(4) {
                        #[cfg(target_arch = "aarch64")]
                        let group: [&[u8]; 4] = std::array::from_fn(|j| rows[start + j]);
                        #[cfg(target_arch = "aarch64")]
                        if std::arch::is_aarch64_feature_detected!("dotprod") {
                            assert_eq!(unsafe { dot.dots_neon(group) }, dot.dots_scalar(group));
                        }
                        #[cfg(target_arch = "aarch64")]
                        if bits == 8
                            && std::arch::is_aarch64_feature_detected!("i8mm")
                            && std::arch::is_aarch64_feature_detected!("dotprod")
                        {
                            assert_eq!(unsafe { dot.dots_i8mm(group) }, dot.dots_scalar(group));
                        }
                        for j in start..start + 4 {
                            let exact = (0..dimension)
                                .map(|i| weights[i] * f64::from(dot.code(rows[j], i)))
                                .sum::<f64>();
                            assert!(
                                (got[j] - exact).abs() <= dot.error,
                                "bits={bits} dim={dimension} magnitude={magnitude}: {} <= {}",
                                (got[j] - exact).abs(),
                                dot.error
                            );
                            let norm = (0..dimension)
                                .map(|i| {
                                    (low[i] + scales[i] * f64::from(dot.code(rows[j], i))).powi(2)
                                })
                                .sum::<f64>()
                                .sqrt();
                            assert!(
                                (got[j] + offset - exact).abs()
                                    <= residual * norm + dot.error * 1e-7 + 1e-100
                            );
                        }
                    }
                }
            }
        }
    }
    #[test]
    fn lookup_transpose_sums_and_error_bounds_match_scalar() {
        for bits in [4, 8] {
            for blocks in [
                1usize, 3, 15, 16, 17, 31, 32, 33, 63, 64, 65, 96, 192, 255, 256, 257, 768, 769,
                1024,
            ] {
                let bytes = if bits == 4 {
                    blocks.div_ceil(2)
                } else {
                    blocks
                };
                let data: Vec<Vec<u8>> = (0..16)
                    .map(|r| (0..bytes + 1).map(|c| (r * 73 + c * 137) as u8).collect())
                    .collect();
                let rows = std::array::from_fn(|r| &data[r][1..]);
                for magnitude in [1e-80, 1., 1e80] {
                    let value = |b: usize, c: usize| {
                        ((b * 19 + c * 37) % 997) as f64 * magnitude - 499. * magnitude
                    };
                    let lut = FastLut::new(blocks, bits, value).unwrap();
                    let want = lut.sums_scalar(rows);
                    #[cfg(target_arch = "x86_64")]
                    if std::is_x86_feature_detected!("avx512f")
                        && std::is_x86_feature_detected!("avx512bw")
                        && std::is_x86_feature_detected!("avx512vbmi")
                    {
                        let scores = unsafe {
                            if bits == 4 {
                                lut.sums_nibbles_vbmi(rows)
                            } else {
                                lut.sums_vbmi(rows)
                            }
                        };
                        assert_eq!(scores, want, "bits={bits} blocks={blocks}");
                    }
                    #[cfg(target_arch = "x86_64")]
                    if std::is_x86_feature_detected!("avx2") {
                        assert_eq!(
                            unsafe { lut.sums_avx2(rows) },
                            want,
                            "bits={bits} blocks={blocks}"
                        );
                    }
                    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
                    assert_eq!(
                        unsafe {
                            if bits == 4 {
                                lut.sums_neon::<4>(rows)
                            } else {
                                lut.sums_neon::<8>(rows)
                            }
                        },
                        want,
                        "bits={bits} blocks={blocks}"
                    );
                    let got = lut.dots(rows);
                    for r in 0..16 {
                        let exact = (0..blocks)
                            .map(|b| {
                                let c = if bits == 4 {
                                    usize::from((rows[r][b / 2] >> ((b % 2) * 4)) & 15)
                                } else {
                                    usize::from(rows[r][b])
                                };
                                value(b, c)
                            })
                            .sum::<f64>();
                        assert!(
                            (got[r] - exact).abs() <= lut.error,
                            "bits={bits} blocks={blocks}"
                        );
                    }
                }
                let lut = FastLut::new(blocks, bits, |_, c| c as f64).unwrap();
                let saturated = vec![255; bytes];
                let rows = [saturated.as_slice(); 16];
                #[cfg(target_arch = "x86_64")]
                if std::is_x86_feature_detected!("avx512f")
                    && std::is_x86_feature_detected!("avx512bw")
                    && std::is_x86_feature_detected!("avx512vbmi")
                {
                    let scores = unsafe {
                        if bits == 4 {
                            lut.sums_nibbles_vbmi(rows)
                        } else {
                            lut.sums_vbmi(rows)
                        }
                    };
                    assert_eq!(scores, lut.sums_scalar(rows));
                }
                assert_eq!(
                    lut.sums_scalar(rows),
                    [(0..blocks)
                        .map(|b| u32::from(lut.weights[b / 4]) * 255)
                        .sum::<u32>(); 16]
                );
                #[cfg(target_arch = "x86_64")]
                if std::is_x86_feature_detected!("avx2") {
                    assert_eq!(unsafe { lut.sums_avx2(rows) }, lut.sums_scalar(rows));
                }
                #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
                assert_eq!(
                    unsafe {
                        if bits == 4 {
                            lut.sums_neon::<4>(rows)
                        } else {
                            lut.sums_neon::<8>(rows)
                        }
                    },
                    lut.sums_scalar(rows)
                );
            }
        }
    }
}
