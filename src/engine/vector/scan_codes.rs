//! Compact scan codes with strict error bounds for exact IVF list scans.
//!
//! An unquantized IVF index scans every row of its probed lists. With wide
//! rows that scan is bound by memory bandwidth, not arithmetic. Each row
//! therefore also keeps an 8-bit per-dimension code `ŷ = low + scale · c`
//! of `y` (the row itself, or the unit row for COSINE) together with the
//! exact residual norm `‖y − ŷ‖` and `‖ŷ‖`. For a query `q`,
//!
//! ```text
//!   |q·y − q·ŷ| ≤ ‖q‖ · ‖y − ŷ‖          (Cauchy–Schwarz)
//!   ‖q − y‖ ≥ ‖q − ŷ‖ − ‖y − ŷ‖          (triangle inequality)
//! ```
//!
//! turn the cheap code estimate into a lower and an upper bound of the row's
//! exact ordering distance. Rounding of the estimate and of the exact scorers
//! is covered by explicit worst-case margins, so the bounds hold for the
//! distance the exact kernels actually compute. A scan can then skip every
//! row whose lower bound cannot beat the current k-th exact distance without
//! changing its result: the codes only decide which rows need their exact
//! payload, never which rows are returned.
use super::centroids::Isa;
use super::distance::Metric;
use crate::types::QueryError;
use crate::vector::VectorDataType;

/// `err: f32`, `norm: f32`, then one code byte per dimension.
pub(crate) const RECORD_HEADER: usize = 8;
const LEVELS: f64 = 255.0;
/// Unit roundoff doubled (covers separate multiply/add rounding).
const ROUNDING: f64 = f32::EPSILON as f64;
const CODEC_VERSION: u8 = 1;

/// Per-dimension affine 8-bit code shared by every row of one index.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ScanCodec {
    metric: Metric,
    low: Vec<f32>,
    scale: Vec<f32>,
}

/// Whether rows of this shape gain from a code: numeric, a bounded metric,
/// and an exact payload at least 1.5× the code record.
pub(crate) fn eligible(datatype: VectorDataType, dimension: u32, metric: Metric) -> bool {
    let dim = dimension as usize;
    matches!(
        datatype,
        VectorDataType::Float32 | VectorDataType::Float16 | VectorDataType::BFloat16
    ) && matches!(metric, Metric::L2 | Metric::Cosine | Metric::Dot)
        && dim >= 16
        && 2 * datatype.payload_len(dimension) >= 3 * (dim + RECORD_HEADER)
}

/// `y` of a row in f64: the row, or the unit row for COSINE. `None` when the
/// row is outside the bounded domain (non-finite, or a degenerate norm).
pub(super) fn coded_space(values: &[f32], metric: Metric) -> Option<Vec<f64>> {
    let mut y: Vec<f64> = values.iter().map(|&v| f64::from(v)).collect();
    if y.iter().any(|v| !v.is_finite()) {
        return None;
    }
    if metric == Metric::Cosine {
        let norm = y.iter().map(|v| v * v).sum::<f64>().sqrt();
        if !norm.is_normal() || !(1e-150..=1e150).contains(&norm) {
            return None;
        }
        for v in &mut y {
            *v /= norm;
        }
    }
    Some(y)
}

/// The smallest f32 that is not below `value` (finite, non-negative input).
pub(super) fn f32_at_least(value: f64) -> f32 {
    let mut rounded = value as f32;
    if f64::from(rounded) < value {
        rounded = f32::from_bits(rounded.to_bits() + 1);
    }
    rounded
}

impl ScanCodec {
    /// Fit per-dimension ranges to a training sample. `None` when the sample
    /// has no row in the bounded domain or a range is not representable.
    pub(crate) fn train<T: AsRef<[f32]>>(
        dimension: usize,
        metric: Metric,
        sample: impl IntoIterator<Item = T>,
    ) -> Option<Self> {
        let mut low = vec![f64::INFINITY; dimension];
        let mut high = vec![f64::NEG_INFINITY; dimension];
        let mut rows = 0usize;
        for values in sample {
            let values = values.as_ref();
            if values.len() != dimension {
                return None;
            }
            let Some(y) = coded_space(values, metric) else {
                continue;
            };
            rows += 1;
            for ((lo, hi), v) in low.iter_mut().zip(&mut high).zip(y) {
                *lo = lo.min(v);
                *hi = hi.max(v);
            }
        }
        if rows == 0 {
            return None;
        }
        let mut codec = Self {
            metric,
            low: Vec::with_capacity(dimension),
            scale: Vec::with_capacity(dimension),
        };
        for (lo, hi) in low.into_iter().zip(high) {
            let base = lo as f32;
            let step = ((hi - f64::from(base)) / LEVELS) as f32;
            if !base.is_finite() || !step.is_finite() || step < 0.0 {
                return None;
            }
            codec.low.push(base);
            codec.scale.push(step);
        }
        Some(codec)
    }

    pub(crate) fn dimension(&self) -> usize {
        self.low.len()
    }

    /// A codec over explicit per-dimension coded-space ranges (`low[i]` ≤
    /// `high[i]`, finite). Values outside a range are clamped when encoded;
    /// their recorded residual keeps every bound exact. `None` when a range
    /// is not representable.
    pub(crate) fn from_ranges(metric: Metric, low: &[f64], high: &[f64]) -> Option<Self> {
        if low.is_empty()
            || low.len() != high.len()
            || !matches!(metric, Metric::L2 | Metric::Cosine | Metric::Dot)
        {
            return None;
        }
        let mut codec = Self {
            metric,
            low: Vec::with_capacity(low.len()),
            scale: Vec::with_capacity(low.len()),
        };
        for (&lo, &hi) in low.iter().zip(high) {
            if !lo.is_finite() || !hi.is_finite() {
                return None;
            }
            let base = lo as f32;
            let step = ((hi.max(lo) - f64::from(base)) / LEVELS).max(0.0) as f32;
            if !base.is_finite() || !step.is_finite() {
                return None;
            }
            codec.low.push(base);
            codec.scale.push(step);
        }
        Some(codec)
    }

    pub(crate) fn metric(&self) -> Metric {
        self.metric
    }

    /// Residual norm above which a row's code is too coarse to navigate on:
    /// four times the RMS rounding error of a row inside every range, so
    /// only rows clamped by a clipped range exceed it.
    pub(crate) fn exact_residual_limit(&self) -> f32 {
        let rounding: f64 = self
            .scale
            .iter()
            .map(|&step| f64::from(step) * f64::from(step) / 12.0)
            .sum();
        (4.0 * rounding.sqrt()) as f32
    }

    /// Recorded residual norm `‖y − ŷ‖` of an encoded record.
    #[inline]
    pub(crate) fn record_residual(record: &[u8]) -> f32 {
        f32::from_le_bytes([record[0], record[1], record[2], record[3]])
    }

    pub(crate) fn record_len(&self) -> usize {
        RECORD_HEADER + self.dimension()
    }

    /// Symmetric construction distance between decoded navigation rows. Codes
    /// guide ANN topology only; callers retain exact rows for coarse residuals.
    pub(crate) fn construction_distance(&self, a: &[u8], b: &[u8]) -> f64 {
        let a = &a[RECORD_HEADER..];
        let b = &b[RECORD_HEADER..];
        debug_assert_eq!(a.len(), self.dimension());
        debug_assert_eq!(b.len(), self.dimension());
        let dot = self.metric == Metric::Dot;
        let value = match Isa::detected() {
            #[cfg(target_arch = "x86_64")]
            Isa::Avx512 => unsafe {
                construction_distance_avx512(a, b, &self.low, &self.scale, dot)
            },
            #[cfg(target_arch = "x86_64")]
            Isa::Avx2
                if std::is_x86_feature_detected!("avx2")
                    && std::is_x86_feature_detected!("fma") =>
            unsafe { construction_distance_avx2(a, b, &self.low, &self.scale, dot) },
            #[cfg(target_arch = "aarch64")]
            Isa::Neon => unsafe { construction_distance_neon(a, b, &self.low, &self.scale, dot) },
            _ => return self.construction_distance_scalar(a, b),
        };
        let value = f64::from(value);
        if !value.is_finite() || value.abs() < 1e-30 {
            return self.construction_distance_scalar(a, b);
        }
        match self.metric {
            Metric::Dot => -value,
            Metric::Cosine => value * 0.5,
            _ => value,
        }
    }

    fn construction_distance_scalar(&self, a: &[u8], b: &[u8]) -> f64 {
        let value: f64 = a
            .iter()
            .zip(b)
            .zip(self.low.iter().zip(&self.scale))
            .map(|((&a, &b), (&low, &scale))| {
                let (a, b, low, scale) =
                    (f64::from(a), f64::from(b), f64::from(low), f64::from(scale));
                if self.metric == Metric::Dot {
                    (low + scale * a) * (low + scale * b)
                } else {
                    ((a - b) * scale).powi(2)
                }
            })
            .sum();
        match self.metric {
            Metric::Dot => -value,
            Metric::Cosine => value * 0.5,
            _ => value,
        }
    }

    pub(crate) fn allocated_bytes(&self) -> usize {
        self.dimension() * 8 + std::mem::size_of::<Self>()
    }

    /// Write `values`' code record into `out` (`record_len` bytes). Returns
    /// `false` (leaving `out` unspecified) for rows outside the bounded
    /// domain; such rows are always scored exactly.
    pub(crate) fn encode(&self, values: &[f32], out: &mut [u8]) -> bool {
        if values.len() != self.dimension() || out.len() != self.record_len() {
            return false;
        }
        let Some(y) = coded_space(values, self.metric) else {
            return false;
        };
        let (mut residual, mut norm) = (0.0f64, 0.0f64);
        for (i, v) in y.into_iter().enumerate() {
            let (low, scale) = (f64::from(self.low[i]), f64::from(self.scale[i]));
            let code = if scale > 0.0 {
                ((v - low) / scale).round().clamp(0.0, LEVELS)
            } else {
                0.0
            };
            let decoded = low + scale * code;
            residual += (v - decoded) * (v - decoded);
            norm += decoded * decoded;
            out[RECORD_HEADER + i] = code as u8;
        }
        // Inflate the f64 reductions' own rounding before narrowing upward.
        let slack = 1.0 + 4.0 * f64::EPSILON * self.dimension() as f64;
        let residual = f32_at_least(residual.sqrt() * slack);
        let norm = norm.sqrt() as f32;
        if !residual.is_finite() || !norm.is_finite() {
            return false;
        }
        out[..4].copy_from_slice(&residual.to_le_bytes());
        out[4..8].copy_from_slice(&norm.to_le_bytes());
        true
    }

    pub(crate) fn serialize(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(6 + self.dimension() * 8);
        out.push(CODEC_VERSION);
        out.push(self.metric.as_u8());
        out.extend_from_slice(&(self.dimension() as u32).to_le_bytes());
        for v in self.low.iter().chain(&self.scale) {
            out.extend_from_slice(&v.to_le_bytes());
        }
        out
    }

    pub(crate) fn deserialize(bytes: &[u8]) -> Result<Self, QueryError> {
        let corrupt = super::persistence::corrupt;
        if bytes.len() < 6 || bytes[0] != CODEC_VERSION {
            return Err(corrupt());
        }
        let metric = Metric::from_u8(bytes[1]).ok_or_else(corrupt)?;
        let dimension = u32::from_le_bytes(bytes[2..6].try_into().map_err(|_| corrupt())?);
        let dimension = dimension as usize;
        if !matches!(metric, Metric::L2 | Metric::Cosine | Metric::Dot)
            || dimension == 0
            || bytes.len() != 6 + dimension * 8
        {
            return Err(corrupt());
        }
        let floats: Vec<f32> = bytes[6..]
            .chunks_exact(4)
            .map(|v| f32::from_le_bytes([v[0], v[1], v[2], v[3]]))
            .collect();
        let (low, scale) = floats.split_at(dimension);
        if low.iter().chain(scale).any(|v| !v.is_finite()) || scale.iter().any(|v| *v < 0.0) {
            return Err(corrupt());
        }
        Ok(Self {
            metric,
            low: low.to_vec(),
            scale: scale.to_vec(),
        })
    }
}

/// Prepared decoded-code scorer for construction only. COSINE codes use
/// half squared Euclidean distance, matching construction_distance
/// in scale. Original payloads remain the fallback for coarse residuals.
#[derive(Debug)]
pub(crate) struct ScanConstructionQuery {
    query: ScanQuery,
    multiplier: f64,
}
impl ScanConstructionQuery {
    pub(crate) fn new(codec: &ScanCodec, record: &[u8]) -> Option<Self> {
        if record.len() != codec.record_len() || !ScanCodec::record_residual(record).is_finite() {
            return None;
        }
        let q: Vec<f64> = record[RECORD_HEADER..]
            .iter()
            .enumerate()
            .map(|(i, &code)| f64::from(codec.low[i]) + f64::from(codec.scale[i]) * f64::from(code))
            .collect();
        let metric = if codec.metric == Metric::Cosine {
            Metric::L2
        } else {
            codec.metric
        };
        Some(Self {
            query: ScanQuery::from_coded_space(codec, &q, CodeKernel::detected(), metric)?,
            multiplier: if codec.metric == Metric::Cosine {
                0.5
            } else {
                1.0
            },
        })
    }
    #[inline]
    pub(crate) fn estimate(&self, record: &[u8]) -> Option<f64> {
        let distance = self.query.estimate(record) * self.multiplier;
        let norm = f64::from(f32::from_le_bytes(record[4..8].try_into().ok()?));
        let error = if self.query.metric == Metric::Dot {
            self.query.estimate_error
        } else {
            2.0 * self.query.estimate_error
                + 8.0 * ROUNDING * norm * norm
                + 1e-12 * (self.query.squared + norm * norm + 1.0)
        } * self.multiplier;
        (distance.is_finite() && error.is_finite() && distance.abs() > 4.0 * error)
            .then_some(distance)
    }
}

/// One query prepared against a codec: `q·ŷ ≈ bias + Σ weights[i]·code[i]`.
#[derive(Debug)]
pub(crate) struct ScanQuery {
    metric: Metric,
    weights: CodeWeights,
    bias: f64,
    /// Worst-case error of the estimate of `q·ŷ`.
    estimate_error: f64,
    /// `‖q‖` in the coded space (1 for COSINE) and `‖q‖²`.
    norm: f64,
    squared: f64,
    /// Relative worst-case rounding of an exact scorer.
    exact_rounding: f64,
}

impl ScanQuery {
    /// `None` when the query is outside the bounded domain; callers then
    /// score every row exactly.
    pub(crate) fn new(codec: &ScanCodec, query: &[f32]) -> Option<Self> {
        Self::with_kernel(codec, query, CodeKernel::detected())
    }

    fn with_kernel(codec: &ScanCodec, query: &[f32], kernel: CodeKernel) -> Option<Self> {
        let dim = codec.dimension();
        if query.len() != dim {
            return None;
        }
        let q = coded_space(query, codec.metric)?;
        Self::from_coded_space(codec, &q, kernel, codec.metric)
    }

    fn from_coded_space(
        codec: &ScanCodec,
        q: &[f64],
        kernel: CodeKernel,
        metric: Metric,
    ) -> Option<Self> {
        let dim = codec.dimension();
        let squared: f64 = q.iter().map(|v| v * v).sum();
        let norm = squared.sqrt();
        if !squared.is_finite() || (metric != Metric::Dot && !squared.is_normal()) {
            return None;
        }
        let (mut bias, mut bias_magnitude) = (0.0f64, 0.0f64);
        let mut weights = Vec::with_capacity(dim);
        for (i, &v) in q.iter().enumerate() {
            weights.push(v * f64::from(codec.scale[i]));
            bias += v * f64::from(codec.low[i]);
            bias_magnitude += (v * f64::from(codec.low[i])).abs();
        }
        let weights = CodeWeights::with_kernel(&weights, kernel)?;
        let estimate_error = weights.error + 1e-12 * bias_magnitude;
        // Exact scorers may reduce sequentially in f32 with separate multiply
        // and add roundings, and COSINE divides by two reduced norms.
        let exact_rounding = 2.0 * (dim + 32) as f64 * ROUNDING;
        if !estimate_error.is_finite() || !bias.is_finite() {
            return None;
        }
        Some(Self {
            metric,
            weights,
            bias,
            estimate_error,
            norm,
            squared,
            exact_rounding,
        })
    }

    /// Code estimate of the row's ordering distance, on the scale of the
    /// exact scorers (`1 − cos`, `−dot`, squared L2). It navigates; only
    /// [`Self::bounds_batch`] or an exact score may decide a result.
    #[inline]
    pub(crate) fn estimate(&self, record: &[u8]) -> f64 {
        self.estimate_from_dot(record, self.weights.dot(&record[RECORD_HEADER..]))
    }

    /// [`Self::estimate`] for four records at once; each lane equals the
    /// single-record value.
    #[inline]
    pub(crate) fn estimate_batch4(&self, records: [&[u8]; 4]) -> [f64; 4] {
        let dots = self
            .weights
            .dot_batch(records.map(|record| &record[RECORD_HEADER..]));
        std::array::from_fn(|j| self.estimate_from_dot(records[j], dots[j]))
    }

    #[inline]
    fn estimate_from_dot(&self, record: &[u8], dot: f64) -> f64 {
        let estimate = self.bias + dot;
        match self.metric {
            Metric::Cosine => 1.0 - estimate,
            Metric::Dot => -estimate,
            _ => {
                let coded_norm = f64::from(f32::from_le_bytes([
                    record[4], record[5], record[6], record[7],
                ]));
                (self.squared + coded_norm * coded_norm - 2.0 * estimate).max(0.0)
            }
        }
    }

    /// Lower and upper bounds of the exact ordering distance of the row
    /// whose code record is `record`.
    #[inline]
    #[cfg(test)]
    pub(crate) fn bounds(&self, record: &[u8]) -> (f64, f64) {
        self.bounds_from_dot(record, self.weights.dot(&record[RECORD_HEADER..]))
    }

    /// Each bound equals the single-row bound; integer kernels share weights
    /// across independently located records without changing any sum.
    #[inline]
    pub(crate) fn bounds_batch<const N: usize>(&self, records: [&[u8]; N]) -> [(f64, f64); N] {
        let dots = self.weights.dot_batch(records.map(|r| &r[RECORD_HEADER..]));
        std::array::from_fn(|j| self.bounds_from_dot(records[j], dots[j]))
    }

    #[inline]
    fn bounds_from_dot(&self, record: &[u8], dot: f64) -> (f64, f64) {
        let residual = f64::from(f32::from_le_bytes([
            record[0], record[1], record[2], record[3],
        ]));
        let coded_norm = f64::from(f32::from_le_bytes([
            record[4], record[5], record[6], record[7],
        ]));
        let estimate = self.bias + dot;
        let error = self.estimate_error;
        match self.metric {
            Metric::Cosine => {
                let slack = self.exact_rounding;
                (
                    1.0 - (estimate + error + residual) - slack,
                    1.0 - (estimate - error - residual) + slack,
                )
            }
            Metric::Dot => {
                let slack = self.exact_rounding * self.norm * (coded_norm + residual);
                let spread = error + self.norm * residual;
                (-(estimate + spread) - slack, -(estimate - spread) + slack)
            }
            _ => {
                // ‖q − ŷ‖² from the estimate; ‖ŷ‖ was rounded to f32.
                let coded = coded_norm * coded_norm;
                let near = (self.squared + coded * (1.0 - 4.0 * ROUNDING)
                    - 2.0 * (estimate + error))
                    .max(0.0)
                    .sqrt();
                let far = (self.squared + coded * (1.0 + 4.0 * ROUNDING)
                    - 2.0 * (estimate - error))
                    .max(0.0)
                    .sqrt();
                let magnitude = self.norm + coded_norm + residual;
                let slack = self.exact_rounding * magnitude * magnitude;
                let low = (near - residual).max(0.0);
                let high = far + residual;
                (low * low - slack, high * high + slack)
            }
        }
    }
}

/// How `CodeWeights::dot` reduces a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodeKernel {
    /// f32 multiply-add on the given ISA.
    Float(Isa),
    /// Exact 16-bit integer dot products (AVX-512 VNNI `vpdpwssd`) of the
    /// codes with weights rounded to 16 bits.
    #[cfg(target_arch = "x86_64")]
    Vnni,
    /// Exact 16-bit weight products using pairs of ARM signed byte dots.
    #[cfg(target_arch = "aarch64")]
    NeonDot,
}

impl CodeKernel {
    /// The fastest kernel this CPU supports, detected once.
    pub(crate) fn detected() -> Self {
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        if std::arch::is_aarch64_feature_detected!("dotprod") {
            return Self::NeonDot;
        }
        #[cfg(target_arch = "x86_64")]
        {
            static VNNI: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            if *VNNI.get_or_init(|| {
                std::is_x86_feature_detected!("avx512f")
                    && std::is_x86_feature_detected!("avx512bw")
                    && std::is_x86_feature_detected!("avx512vnni")
            }) {
                return Self::Vnni;
            }
        }
        Self::Float(Isa::detected())
    }

    /// Every kernel this CPU can execute (test oracle sweep).
    #[cfg(test)]
    pub(crate) fn supported() -> Vec<Self> {
        let kernels = Isa::supported().into_iter().map(Self::Float);
        #[cfg(target_arch = "aarch64")]
        let kernels = kernels.chain((Self::detected() == Self::NeonDot).then_some(Self::NeonDot));
        #[cfg(target_arch = "x86_64")]
        let kernels = kernels.chain((Self::detected() == Self::Vnni).then_some(Self::Vnni));
        kernels.collect()
    }
}

/// Per-dimension weights of `Σ wᵢ·cᵢ` over 8-bit codes, prepared once per
/// query for one kernel, with that kernel's worst-case absolute error.
#[derive(Debug)]
pub(crate) struct CodeWeights {
    kernel: CodeKernel,
    float: Vec<f32>,
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    integer: Vec<i16>,
    // Full-byte VNNI scans split the same allocation into high and low bytes.
    #[cfg(target_arch = "x86_64")]
    byte_bias: Option<i64>,
    /// `1 / s` for integer weights `round(wᵢ·s)`.
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    inverse_scale: f64,
    /// `127.5 · Σ (wᵢ − round(wᵢ·s)/s)`: the expected weight-rounding term.
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    shift: f64,
    #[cfg(target_arch = "aarch64")]
    integer_bias: i64,
    #[cfg(target_arch = "aarch64")]
    mixed: Vec<u8>,
    error: f64,
}

impl CodeWeights {
    /// Packed four-bit coordinates use the same 0..255 code domain as `dot`.
    /// Decode in registers on VNNI and I8MM; other kernels use bounded scratch.
    pub(crate) fn dot_packed<const N: usize>(
        &self,
        codes: [&[u8]; N],
        dimension: usize,
    ) -> Option<[f64; N]> {
        if dimension > 1024 || codes.iter().any(|row| row.len() < dimension.div_ceil(2)) {
            return None;
        }
        #[cfg(target_arch = "x86_64")]
        if self.kernel == CodeKernel::Vnni && self.byte_bias.is_none() {
            // SAFETY: VNNI dispatch and the row length checks above cover all loads.
            let len = dimension.min(self.integer.len());
            let sums = unsafe { packed_codes_vnni::<N, 4>(codes, &self.integer[..len]) };
            return Some(sums.map(|n| (self.shift + n as f64 * self.inverse_scale) / 17.));
        }
        #[cfg(target_arch = "aarch64")]
        if !self.mixed.is_empty() && self.mixed.len() / 2 == dimension {
            // SAFETY: mixed weights are only prepared after I8MM dispatch;
            // complete packed rows were checked above and every load is bounded.
            let sums = unsafe { integer_codes_mixed_layout::<N, 4>(codes, &self.mixed) };
            return Some(sums.map(|n| (self.shift + n as f64 * self.inverse_scale) / 17.));
        }
        let mut expanded = [[0u8; 1024]; N];
        for (dst, row) in expanded.iter_mut().zip(codes) {
            for (i, value) in dst[..dimension].iter_mut().enumerate() {
                *value = ((row[i / 2] >> ((i % 2) * 4)) & 15) * 17;
            }
        }
        Some(std::array::from_fn(|j| {
            self.dot(&expanded[j][..dimension]) / 17.
        }))
    }

    /// One-bit coordinates expanded to 0/255 directly in the dot registers.
    pub(crate) fn dot_bits<const N: usize>(
        &self,
        codes: [&[u8]; N],
        dimension: usize,
    ) -> Option<[f64; N]> {
        if dimension > 1024 || codes.iter().any(|row| row.len() < dimension.div_ceil(8)) {
            return None;
        }
        #[cfg(target_arch = "x86_64")]
        if self.kernel == CodeKernel::Vnni && self.byte_bias.is_none() {
            // SAFETY: VNNI dispatch and the row length checks above cover all loads.
            let len = dimension.min(self.integer.len());
            let sums = unsafe { packed_codes_vnni::<N, 1>(codes, &self.integer[..len]) };
            return Some(sums.map(|n| self.shift + n as f64 * self.inverse_scale));
        }
        #[cfg(target_arch = "aarch64")]
        if !self.mixed.is_empty() && self.mixed.len() / 2 == dimension {
            // SAFETY: mixed weights prove I8MM support; complete bit rows were
            // validated above and the helper bounds full groups and tails.
            let sums = unsafe { integer_codes_mixed_layout::<N, 1>(codes, &self.mixed) };
            return Some(sums.map(|n| self.shift + n as f64 * self.inverse_scale));
        }
        let mut expanded = [[0u8; 1024]; N];
        for (dst, row) in expanded.iter_mut().zip(codes) {
            for (i, value) in dst[..dimension].iter_mut().enumerate() {
                *value = if row[i / 8] & (1 << (i % 8)) != 0 {
                    255
                } else {
                    0
                };
            }
        }
        Some(std::array::from_fn(|j| self.dot(&expanded[j][..dimension])))
    }

    pub(crate) fn new(weights: &[f64]) -> Option<Self> {
        Self::with_kernel(weights, CodeKernel::detected())
    }

    #[cfg(target_arch = "x86_64")]
    pub(super) fn has_split_bytes(&self) -> bool {
        self.byte_bias.is_some()
    }

    pub(crate) fn for_byte_rows(weights: &[f64], kernel: CodeKernel) -> Option<Self> {
        let prepared = Self::with_kernel(weights, kernel)?;
        #[cfg(target_arch = "x86_64")]
        if kernel == CodeKernel::Vnni && (64..=32768).contains(&weights.len()) {
            let mut prepared = prepared;
            prepared.byte_bias = Some(split_byte_weights(&mut prepared.integer));
            return Some(prepared);
        }
        Some(prepared)
    }

    pub(crate) fn with_kernel(weights: &[f64], kernel: CodeKernel) -> Option<Self> {
        if weights.iter().any(|w| !w.is_finite()) {
            return None;
        }
        match kernel {
            CodeKernel::Float(_) => {
                let float: Vec<f32> = weights.iter().map(|&w| w as f32).collect();
                if float.iter().any(|w| !w.is_finite()) {
                    return None;
                }
                // Narrowed weights are exact inputs; every f32 kernel then
                // reduces at most `len / 8 + 32` sequential roundings per lane
                // (tails included), each separate multiply and add rounding.
                let narrowing: f64 = weights
                    .iter()
                    .zip(&float)
                    .map(|(&w, &f)| (w - f64::from(f)).abs())
                    .sum();
                let depth = (weights.len() / 8 + 32) as f64;
                let reduced: f64 = float.iter().map(|w| f64::from(w.abs())).sum();
                let error = LEVELS * narrowing + depth * ROUNDING * LEVELS * reduced;
                Some(Self {
                    kernel,
                    float,
                    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
                    integer: Vec::new(),
                    #[cfg(target_arch = "x86_64")]
                    byte_bias: None,
                    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
                    inverse_scale: 0.0,
                    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
                    shift: 0.0,
                    #[cfg(target_arch = "aarch64")]
                    integer_bias: 0,
                    #[cfg(target_arch = "aarch64")]
                    mixed: Vec::new(),
                    error: error * (1.0 + 1e-9),
                })
            }
            #[allow(unreachable_patterns)]
            #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
            _ => {
                let magnitude: f64 = weights.iter().map(|w| w.abs()).sum();
                let largest = weights.iter().fold(0.0f64, |m, w| m.max(w.abs()));
                let scale = if largest > 0.0 {
                    f64::from(i16::MAX) / largest
                } else {
                    1.0
                };
                if !scale.is_finite() || !scale.is_normal() {
                    return None;
                }
                let integer: Vec<i16> = weights
                    .iter()
                    .map(|&w| (w * scale).round().clamp(-32767.0, 32767.0) as i16)
                    .collect();
                // Σ δᵢcᵢ with δᵢ = wᵢ − ŵᵢ/s and cᵢ ∈ [0, 255] lies within
                // 127.5·Σ|δᵢ| of 127.5·Σδᵢ. The integer sum itself is exact.
                let (mut shift, mut spread) = (0.0f64, 0.0f64);
                for (&w, &q) in weights.iter().zip(&integer) {
                    let delta = w - f64::from(q) / scale;
                    shift += delta;
                    spread += delta.abs();
                }
                let error = 127.5 * spread + 1e-12 * LEVELS * magnitude;
                #[cfg(target_arch = "aarch64")]
                let (integer, mixed) = if std::arch::is_aarch64_feature_detected!("i8mm") {
                    (Vec::new(), pack_mixed_weights(&integer))
                } else {
                    (integer, Vec::new())
                };
                Some(Self {
                    kernel,
                    float: Vec::new(),
                    #[cfg(target_arch = "aarch64")]
                    mixed,
                    #[cfg(target_arch = "aarch64")]
                    integer_bias: integer.iter().map(|&w| i64::from(w >> 8) * 32768).sum(),
                    integer,
                    #[cfg(target_arch = "x86_64")]
                    byte_bias: None,
                    inverse_scale: 1.0 / scale,
                    shift: 127.5 * shift,
                    error: error * (1.0 + 1e-9),
                })
            }
        }
    }

    /// Worst-case `|dot(codes) − Σ wᵢ·codes[i]|`.
    pub(crate) fn error(&self) -> f64 {
        self.error
    }

    /// `Σ wᵢ·codes[i]` within `error()`; `codes` has one byte per weight.
    #[inline]
    pub(crate) fn dot(&self, codes: &[u8]) -> f64 {
        match self.kernel {
            #[cfg(target_arch = "aarch64")]
            CodeKernel::NeonDot => {
                // SAFETY: dispatch proved dotprod support; slice lengths bound loads.
                let sum = unsafe { self.neon_dots([codes])[0] };
                self.shift + sum as f64 * self.inverse_scale
            }
            CodeKernel::Float(isa) => f64::from(weighted_codes(isa, codes, &self.float)),
            #[cfg(target_arch = "x86_64")]
            CodeKernel::Vnni => {
                if let Some(bias) = self.byte_bias {
                    // SAFETY: this layout is prepared only after VNNI detection.
                    let sum = unsafe { byte_weight_dots([codes], &self.integer, bias)[0] };
                    return self.shift + sum as f64 * self.inverse_scale;
                }
                let len = codes.len().min(self.integer.len());
                // SAFETY: `CodeKernel::detected` confirmed AVX-512F/BW/VNNI;
                // `len` bounds every load.
                let sum = unsafe { integer_codes_vnni(codes.as_ptr(), self.integer.as_ptr(), len) };
                self.shift + sum as f64 * self.inverse_scale
            }
        }
    }
}

impl CodeWeights {
    #[cfg(target_arch = "aarch64")]
    unsafe fn neon_dots<const N: usize>(&self, codes: [&[u8]; N]) -> [i64; N] {
        if !self.mixed.is_empty() {
            // Only prepared on CPUs with I8MM. Whole blocks contain two
            // contiguous weight vectors, eliminating LD2 and code centering.
            integer_codes_mixed(codes, &self.mixed)
        } else {
            integer_codes_neon_batch(codes, &self.integer, self.integer_bias)
        }
    }

    /// [`Self::dot`] of four code rows (each at least as long as the
    /// weights); every lane is identical to the single-row result.
    #[inline]
    pub(crate) fn dot_batch<const N: usize>(&self, codes: [&[u8]; N]) -> [f64; N] {
        match self.kernel {
            #[cfg(target_arch = "aarch64")]
            CodeKernel::NeonDot => {
                // SAFETY: runtime dispatch proved dotprod support.
                let sums = unsafe { self.neon_dots(codes) };
                sums.map(|sum| self.shift + sum as f64 * self.inverse_scale)
            }
            #[cfg(target_arch = "x86_64")]
            CodeKernel::Vnni => {
                if let Some(bias) = self.byte_bias {
                    // SAFETY: this layout is prepared only after VNNI detection.
                    let sums = unsafe { byte_weight_dots(codes, &self.integer, bias) };
                    return sums.map(|sum| self.shift + sum as f64 * self.inverse_scale);
                }
                let len = codes
                    .iter()
                    .fold(self.integer.len(), |len, row| len.min(row.len()));
                // SAFETY: `CodeKernel::detected` confirmed AVX-512F/BW/VNNI;
                // `len` bounds every load of every row.
                let sums = unsafe {
                    integer_codes_vnni_batch(codes.map(<[u8]>::as_ptr), self.integer.as_ptr(), len)
                };
                sums.map(|sum| self.shift + sum as f64 * self.inverse_scale)
            }
            _ => codes.map(|row| self.dot(row)),
        }
    }
}

/// A pair of byte vectors per complete block: signed high and unsigned low.
#[cfg(target_arch = "aarch64")]
fn pack_mixed_weights(weights: &[i16]) -> Vec<u8> {
    let mut out = Vec::with_capacity(weights.len() * 2);
    for block in weights.chunks(16) {
        out.extend(block.iter().map(|&w| (w >> 8) as u8));
        out.extend(block.iter().map(|&w| w as u8));
    }
    out
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "i8mm,dotprod")]
unsafe fn integer_codes_mixed<const N: usize>(rows: [&[u8]; N], packed: &[u8]) -> [i64; N] {
    integer_codes_mixed_layout::<N, 8>(rows, packed)
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "i8mm,dotprod")]
unsafe fn integer_codes_mixed_layout<const N: usize, const BITS: usize>(
    rows: [&[u8]; N],
    packed: &[u8],
) -> [i64; N] {
    use std::arch::aarch64::*;
    let mut total = [0i64; N];
    let mut i = 0;
    let dimension = packed.len() / 2;
    let len = rows
        .iter()
        .fold(dimension, |n, row| n.min(row.len() * (8 / BITS)));
    for block in packed[..len / 16 * 32].chunks(32 * 1024) {
        let mut high = [vdupq_n_s32(0); N];
        let mut low = [vdupq_n_u32(0); N];
        for pair in block.chunks_exact(32) {
            let h = vld1q_s8(pair.as_ptr().cast());
            let l = vld1q_u8(pair.as_ptr().add(16));
            for j in 0..N {
                let row = if BITS == 4 {
                    let bytes = vld1_u8(rows[j].as_ptr().add(i / 2));
                    let low = vand_u8(bytes, vdup_n_u8(15));
                    let high = vshr_n_u8::<4>(bytes);
                    vmulq_u8(
                        vcombine_u8(vzip1_u8(low, high), vzip2_u8(low, high)),
                        vdupq_n_u8(17),
                    )
                } else if BITS == 1 {
                    let bits =
                        vcombine_u8(vdup_n_u8(rows[j][i / 8]), vdup_n_u8(rows[j][i / 8 + 1]));
                    let masks = vcreate_u8(0x8040201008040201);
                    vtstq_u8(bits, vcombine_u8(masks, masks))
                } else {
                    vld1q_u8(rows[j].as_ptr().add(i))
                };
                std::arch::asm!(
                    "usdot {high:v}.4s, {row:v}.16b, {h:v}.16b",
                    "udot {low:v}.4s, {row:v}.16b, {l:v}.16b",
                    high = inout(vreg) high[j], low = inout(vreg) low[j],
                    row = in(vreg) row, h = in(vreg) h, l = in(vreg) l,
                    options(nomem, nostack, preserves_flags),
                );
            }
            i += 16;
        }
        // At most 4096 byte products per lane between widenings.
        for j in 0..N {
            total[j] += 256 * vaddlvq_s32(high[j]) + vaddlvq_u32(low[j]) as i64;
        }
    }
    let tail = &packed[i * 2..];
    let width = (dimension - i).min(16);
    for offset in 0..len - i {
        let w = i16::from_le_bytes([tail[width + offset], tail[offset]]);
        for j in 0..N {
            let code = if BITS == 4 {
                ((rows[j][(i + offset) / 2] >> (((i + offset) % 2) * 4)) & 15) * 17
            } else if BITS == 1 {
                if rows[j][(i + offset) / 8] & (1 << ((i + offset) % 8)) != 0 {
                    255
                } else {
                    0
                }
            } else {
                rows[j][i + offset]
            };
            total[j] += i64::from(w) * i64::from(code);
        }
    }
    total
}

/// Exact i16-weight/u8-code dot. For `s = c - 128` and
/// `w = 256*h + l` (signed high byte, unsigned low byte), two byte dots give
/// `sum(w*c) = 256*sum(h*s) + sum(l*c) + 32768*sum(h)`.
/// Widen every 1024 coordinates, before combining or multiplying sums.
#[cfg(target_arch = "aarch64")]
#[cfg(test)]
#[target_feature(enable = "dotprod")]
unsafe fn integer_codes_neon(codes: &[u8], weights: &[i16], bias: i64) -> i64 {
    integer_codes_neon_batch([codes], weights, bias)[0]
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "dotprod")]
unsafe fn integer_codes_neon_batch<const N: usize>(
    codes: [&[u8]; N],
    weights: &[i16],
    bias: i64,
) -> [i64; N] {
    use std::arch::aarch64::*;
    let len = codes.iter().fold(weights.len(), |n, c| n.min(c.len()));
    let mut bias = bias;
    // The bias covers all weights; short slices are supported by dot().
    for &w in &weights[len..] {
        bias -= i64::from(w >> 8) * 32768;
    }
    let mut total = [bias; N];
    let mut i = 0;
    while i + 16 <= len {
        let end = (i + 1024).min(len / 16 * 16);
        let (mut hi, mut lo) = ([vdupq_n_s32(0); N], [vdupq_n_u32(0); N]);
        while i < end {
            let w = vld2q_u8(weights.as_ptr().add(i).cast());
            for j in 0..N {
                let c = vld1q_u8(codes[j].as_ptr().add(i));
                let centered = vreinterpretq_s8_u8(veorq_u8(c, vdupq_n_u8(128)));
                std::arch::asm!(
                    "sdot {hi:v}.4s, {centered:v}.16b, {high:v}.16b",
                    "udot {lo:v}.4s, {c:v}.16b, {low:v}.16b",
                    hi = inout(vreg) hi[j], lo = inout(vreg) lo[j],
                    c = in(vreg) c, centered = in(vreg) centered,
                    high = in(vreg) vreinterpretq_s8_u8(w.1), low = in(vreg) w.0,
                    options(nomem, nostack, preserves_flags),
                );
            }
            i += 16;
        }
        for j in 0..N {
            total[j] += 256 * vaddlvq_s32(hi[j]) + vaddlvq_u32(lo[j]) as i64;
        }
    }
    while i < len {
        for j in 0..N {
            total[j] +=
                i64::from(weights[i]) * i64::from(codes[j][i]) - i64::from(weights[i] >> 8) * 32768;
        }
        i += 1;
    }
    total
}

/// Dot signed query weights with packed coordinates, then rescale the exact
/// integer sum to the byte domain used by the expanded-code oracle.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw,avx512vnni")]
unsafe fn packed_codes_vnni<const N: usize, const BITS: usize>(
    rows: [&[u8]; N],
    weights: &[i16],
) -> [i64; N] {
    use std::arch::x86_64::*;
    // At most 1024 * 15 * 32767 fits in i32, even for a single-sign row.
    debug_assert!(weights.len() <= 1024 && (BITS == 1 || BITS == 4));
    let mut acc = [_mm512_setzero_si512(); N];
    let mut i = 0;
    while i + 32 <= weights.len() {
        let w = _mm512_loadu_si512(weights.as_ptr().add(i).cast());
        for (row, sum) in rows.iter().zip(&mut acc) {
            if BITS == 4 {
                // Each packed byte contributes two adjacent 16-bit lanes.
                let bytes = _mm_loadu_si128(row.as_ptr().add(i / 2).cast());
                let v = _mm512_cvtepu8_epi32(bytes);
                let lo = _mm512_and_si512(v, _mm512_set1_epi32(15));
                let hi = _mm512_slli_epi32::<12>(_mm512_and_si512(v, _mm512_set1_epi32(0xf0)));
                *sum = _mm512_dpwssd_epi32(*sum, _mm512_or_si512(lo, hi), w);
            } else {
                let bits = std::ptr::read_unaligned(row.as_ptr().add(i / 8).cast::<u32>());
                *sum = _mm512_dpwssd_epi32(*sum, _mm512_maskz_set1_epi16(bits, 1), w);
            }
        }
        i += 32;
    }
    std::array::from_fn(|j| {
        let mut sum = _mm512_reduce_add_epi32(acc[j]);
        let per_byte = 8 / BITS;
        for (k, &weight) in weights.iter().enumerate().skip(i) {
            let code = (rows[j][k / per_byte] >> ((k % per_byte) * BITS)) & ((1 << BITS) - 1);
            sum += i32::from(code) * i32::from(weight);
        }
        i64::from(sum) * (255 / ((1 << BITS) - 1))
    })
}

/// Store 64 signed high bytes then 64 unsigned low bytes per full block, in
/// the original query allocation. A partial block keeps ordinary i16 weights.
#[cfg(target_arch = "x86_64")]
fn split_byte_weights(weights: &mut [i16]) -> i64 {
    let mut low_sum = 0i64;
    for chunk in weights.chunks_exact_mut(64) {
        let block: [i16; 64] = chunk.try_into().unwrap();
        for (i, pair) in block.chunks_exact(2).enumerate() {
            let [l0, h0] = pair[0].to_le_bytes();
            let [l1, h1] = pair[1].to_le_bytes();
            chunk[i] = i16::from_le_bytes([h0, h1]);
            chunk[32 + i] = i16::from_le_bytes([l0, l1]);
            low_sum += i64::from(l0) + i64::from(l1);
        }
    }
    low_sum * 128
}

/// For unsigned code c and weight 256*h+l, evaluate 256*c*h + (c-128)*l
/// and restore 128*sum(l) once. For up to 32768 coordinates each horizontal
/// sum fits in i32. Combine the two sums only after widening.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw,avx512vnni")]
unsafe fn byte_weight_dots<const N: usize>(
    rows: [&[u8]; N],
    weights: &[i16],
    bias: i64,
) -> [i64; N] {
    use std::arch::x86_64::*;
    let len = rows.iter().fold(weights.len(), |n, row| n.min(row.len()));
    let packed_len = weights.len() / 64 * 64;
    // A truncated input cannot use the complete query's low-byte correction.
    if len < packed_len {
        return rows.map(|row| {
            (0..len)
                .map(|i| {
                    let block = &weights[i / 64 * 64..];
                    let pair = i % 64 / 2;
                    let high = block[pair].to_le_bytes()[i % 2];
                    let low = block[32 + pair].to_le_bytes()[i % 2];
                    i64::from(i16::from_le_bytes([low, high])) * i64::from(row[i])
                })
                .sum()
        });
    }
    let mut high = [_mm512_setzero_si512(); N];
    let mut low = high;
    for i in (0..packed_len).step_by(64) {
        let h = _mm512_loadu_si512(weights.as_ptr().add(i).cast());
        let l = _mm512_loadu_si512(weights.as_ptr().add(i + 32).cast());
        for j in 0..N {
            let c = _mm512_loadu_si512(rows[j].as_ptr().add(i).cast());
            high[j] = _mm512_dpbusd_epi32(high[j], c, h);
            let centered = _mm512_xor_si512(c, _mm512_set1_epi8(-128));
            low[j] = _mm512_dpbusd_epi32(low[j], l, centered);
        }
    }
    std::array::from_fn(|j| {
        let mut sum = 256 * i64::from(_mm512_reduce_add_epi32(high[j]))
            + i64::from(_mm512_reduce_add_epi32(low[j]))
            + bias;
        for i in packed_len..len {
            sum += i64::from(weights[i]) * i64::from(rows[j][i]);
        }
        sum
    })
}

/// [`integer_codes_vnni`] over multiple rows sharing each weight load. Every
/// accumulator sees the same per-block product count as the single-row
/// kernel (32 per lane per 1024 dimensions), so sums stay exact.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw,avx512vnni")]
unsafe fn integer_codes_vnni_batch<const N: usize>(
    codes: [*const u8; N],
    weights: *const i16,
    len: usize,
) -> [i64; N] {
    use std::arch::x86_64::*;
    let mut total = [0i64; N];
    let mut i = 0;
    while i + 32 <= len {
        let block_end = (i + 1024).min(len - (len - i) % 32);
        let mut acc = [_mm512_setzero_si512(); N];
        while i + 32 <= block_end {
            let w = _mm512_loadu_si512(weights.add(i).cast());
            for (row, acc) in acc.iter_mut().enumerate() {
                let c = _mm512_cvtepu8_epi16(_mm256_loadu_si256(codes[row].add(i).cast()));
                *acc = _mm512_dpwssd_epi32(*acc, c, w);
            }
            i += 32;
        }
        for (row, acc) in acc.iter().enumerate() {
            let low = _mm512_cvtepi32_epi64(_mm512_castsi512_si256(*acc));
            let high = _mm512_cvtepi32_epi64(_mm512_extracti64x4_epi64::<1>(*acc));
            total[row] += _mm512_reduce_add_epi64(_mm512_add_epi64(low, high));
        }
    }
    while i < len {
        for (row, total) in total.iter_mut().enumerate() {
            *total += i64::from(*codes[row].add(i)) * i64::from(*weights.add(i));
        }
        i += 1;
    }
    total
}

/// `Σ weights[i] · codes[i]` in f32 with at most `len / 8 + 32` sequential
/// roundings per lane on every kernel.
#[inline]
fn weighted_codes(isa: Isa, codes: &[u8], weights: &[f32]) -> f32 {
    let len = codes.len().min(weights.len());
    match isa {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: `Isa::detected` confirmed AVX-512F; `len` bounds every load.
        Isa::Avx512 => unsafe { weighted_codes_avx512(codes.as_ptr(), weights.as_ptr(), len) },
        #[cfg(target_arch = "x86_64")]
        // SAFETY: `Isa::detected` confirmed AVX2 and FMA; `len` bounds loads.
        Isa::Avx2 => unsafe { weighted_codes_avx2(codes.as_ptr(), weights.as_ptr(), len) },
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is baseline on aarch64; `len` bounds every load.
        Isa::Neon => unsafe { weighted_codes_neon(codes.as_ptr(), weights.as_ptr(), len) },
        _ => weighted_codes_scalar(&codes[..len], &weights[..len]),
    }
}

/// Exact `Σ weights[i] · codes[i]`. Blocks of 1024 dimensions keep every
/// 32-bit lane below 2³¹ (at most 11 pair products of ≤ 2·255·32767 per
/// accumulator, four accumulators summed) before widening to 64 bits.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw,avx512vnni")]
unsafe fn integer_codes_vnni(codes: *const u8, weights: *const i16, len: usize) -> i64 {
    use std::arch::x86_64::*;
    let product = |offset: usize, acc: __m512i| {
        let c = _mm512_cvtepu8_epi16(_mm256_loadu_si256(codes.add(offset).cast()));
        _mm512_dpwssd_epi32(acc, c, _mm512_loadu_si512(weights.add(offset).cast()))
    };
    let mut total = 0i64;
    let mut i = 0;
    while i + 32 <= len {
        let block_end = (i + 1024).min(len - (len - i) % 32);
        let mut acc = [_mm512_setzero_si512(); 4];
        while i + 128 <= block_end {
            for (k, acc) in acc.iter_mut().enumerate() {
                *acc = product(i + 32 * k, *acc);
            }
            i += 128;
        }
        while i + 32 <= block_end {
            acc[0] = product(i, acc[0]);
            i += 32;
        }
        let sum = _mm512_add_epi32(
            _mm512_add_epi32(acc[0], acc[1]),
            _mm512_add_epi32(acc[2], acc[3]),
        );
        let low = _mm512_cvtepi32_epi64(_mm512_castsi512_si256(sum));
        let high = _mm512_cvtepi32_epi64(_mm512_extracti64x4_epi64::<1>(sum));
        total += _mm512_reduce_add_epi64(_mm512_add_epi64(low, high));
    }
    while i < len {
        total += i64::from(*codes.add(i)) * i64::from(*weights.add(i));
        i += 1;
    }
    total
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
unsafe fn construction_distance_avx512(
    a: &[u8],
    b: &[u8],
    low: &[f32],
    scale: &[f32],
    dot: bool,
) -> f32 {
    use std::arch::x86_64::*;
    let mut sums = [_mm512_setzero_ps(); 4];
    let mut i = 0;
    while i + 16 <= a.len() {
        let av = _mm512_cvtepi32_ps(_mm512_cvtepu8_epi32(_mm_loadu_si128(
            a.as_ptr().add(i).cast(),
        )));
        let bv = _mm512_cvtepi32_ps(_mm512_cvtepu8_epi32(_mm_loadu_si128(
            b.as_ptr().add(i).cast(),
        )));
        let s = _mm512_loadu_ps(scale.as_ptr().add(i));
        let lane = (i / 16) % 4;
        if dot {
            let l = _mm512_loadu_ps(low.as_ptr().add(i));
            sums[lane] = _mm512_fmadd_ps(
                _mm512_fmadd_ps(av, s, l),
                _mm512_fmadd_ps(bv, s, l),
                sums[lane],
            );
        } else {
            let d = _mm512_mul_ps(_mm512_sub_ps(av, bv), s);
            sums[lane] = _mm512_fmadd_ps(d, d, sums[lane]);
        }
        i += 16;
    }
    let mut value = _mm512_reduce_add_ps(_mm512_add_ps(
        _mm512_add_ps(sums[0], sums[1]),
        _mm512_add_ps(sums[2], sums[3]),
    ));
    while i < a.len() {
        let (av, bv) = (f32::from(a[i]), f32::from(b[i]));
        value += if dot {
            (low[i] + scale[i] * av) * (low[i] + scale[i] * bv)
        } else {
            ((av - bv) * scale[i]).powi(2)
        };
        i += 1;
    }
    value
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn construction_distance_avx2(
    a: &[u8],
    b: &[u8],
    low: &[f32],
    scale: &[f32],
    dot: bool,
) -> f32 {
    use std::arch::x86_64::*;
    let mut sums = [_mm256_setzero_ps(); 4];
    let mut i = 0;
    while i + 8 <= a.len() {
        let av = _mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(_mm_loadl_epi64(
            a.as_ptr().add(i).cast(),
        )));
        let bv = _mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(_mm_loadl_epi64(
            b.as_ptr().add(i).cast(),
        )));
        let s = _mm256_loadu_ps(scale.as_ptr().add(i));
        let lane = (i / 8) % 4;
        if dot {
            let l = _mm256_loadu_ps(low.as_ptr().add(i));
            sums[lane] = _mm256_fmadd_ps(
                _mm256_fmadd_ps(av, s, l),
                _mm256_fmadd_ps(bv, s, l),
                sums[lane],
            );
        } else {
            let d = _mm256_mul_ps(_mm256_sub_ps(av, bv), s);
            sums[lane] = _mm256_fmadd_ps(d, d, sums[lane]);
        }
        i += 8;
    }
    let sum = _mm256_add_ps(
        _mm256_add_ps(sums[0], sums[1]),
        _mm256_add_ps(sums[2], sums[3]),
    );
    let half = _mm_add_ps(_mm256_castps256_ps128(sum), _mm256_extractf128_ps(sum, 1));
    let pair = _mm_add_ps(half, _mm_movehl_ps(half, half));
    let mut value = _mm_cvtss_f32(_mm_add_ss(pair, _mm_shuffle_ps(pair, pair, 1)));
    while i < a.len() {
        let (av, bv) = (f32::from(a[i]), f32::from(b[i]));
        value += if dot {
            (low[i] + scale[i] * av) * (low[i] + scale[i] * bv)
        } else {
            ((av - bv) * scale[i]).powi(2)
        };
        i += 1;
    }
    value
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn construction_distance_neon(
    a: &[u8],
    b: &[u8],
    low: &[f32],
    scale: &[f32],
    dot: bool,
) -> f32 {
    use std::arch::aarch64::*;
    let mut sums = [vdupq_n_f32(0.0); 4];
    let mut i = 0;
    while i + 8 <= a.len() {
        let av = vmovl_u8(vld1_u8(a.as_ptr().add(i)));
        let bv = vmovl_u8(vld1_u8(b.as_ptr().add(i)));
        for (part, (av, bv)) in [
            (vget_low_u16(av), vget_low_u16(bv)),
            (vget_high_u16(av), vget_high_u16(bv)),
        ]
        .into_iter()
        .enumerate()
        {
            let j = i + part * 4;
            let av = vcvtq_f32_u32(vmovl_u16(av));
            let bv = vcvtq_f32_u32(vmovl_u16(bv));
            let s = vld1q_f32(scale.as_ptr().add(j));
            let lane = (j / 4) % 4;
            if dot {
                let l = vld1q_f32(low.as_ptr().add(j));
                sums[lane] = vfmaq_f32(sums[lane], vfmaq_f32(l, av, s), vfmaq_f32(l, bv, s));
            } else {
                let d = vmulq_f32(vsubq_f32(av, bv), s);
                sums[lane] = vfmaq_f32(sums[lane], d, d);
            }
        }
        i += 8;
    }
    let mut value = vaddvq_f32(vaddq_f32(
        vaddq_f32(sums[0], sums[1]),
        vaddq_f32(sums[2], sums[3]),
    ));
    while i < a.len() {
        let (av, bv) = (f32::from(a[i]), f32::from(b[i]));
        value += if dot {
            (low[i] + scale[i] * av) * (low[i] + scale[i] * bv)
        } else {
            ((av - bv) * scale[i]).powi(2)
        };
        i += 1;
    }
    value
}

fn weighted_codes_scalar(codes: &[u8], weights: &[f32]) -> f32 {
    let mut lanes = [0.0f32; 8];
    let mut blocks = codes.chunks_exact(8).zip(weights.chunks_exact(8));
    for (c, w) in &mut blocks {
        for lane in 0..8 {
            lanes[lane] += f32::from(c[lane]) * w[lane];
        }
    }
    let tail = codes.len() / 8 * 8;
    let mut total = ((lanes[0] + lanes[4]) + (lanes[1] + lanes[5]))
        + ((lanes[2] + lanes[6]) + (lanes[3] + lanes[7]));
    for (c, w) in codes[tail..].iter().zip(&weights[tail..]) {
        total += f32::from(*c) * w;
    }
    total
}

#[cfg(target_arch = "aarch64")]
unsafe fn weighted_codes_neon(codes: *const u8, weights: *const f32, len: usize) -> f32 {
    use std::arch::aarch64::*;
    let mut acc = [vdupq_n_f32(0.0); 4];
    let mut i = 0;
    while i + 16 <= len {
        let bytes = vld1q_u8(codes.add(i));
        let low = vmovl_u8(vget_low_u8(bytes));
        let high = vmovl_u8(vget_high_u8(bytes));
        let values = [
            vmovl_u16(vget_low_u16(low)),
            vmovl_u16(vget_high_u16(low)),
            vmovl_u16(vget_low_u16(high)),
            vmovl_u16(vget_high_u16(high)),
        ];
        for j in 0..4 {
            acc[j] = vfmaq_f32(
                acc[j],
                vcvtq_f32_u32(values[j]),
                vld1q_f32(weights.add(i + j * 4)),
            );
        }
        i += 16;
    }
    let mut total = vaddvq_f32(vaddq_f32(
        vaddq_f32(acc[0], acc[1]),
        vaddq_f32(acc[2], acc[3]),
    ));
    while i < len {
        total += f32::from(*codes.add(i)) * *weights.add(i);
        i += 1;
    }
    total
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
unsafe fn weighted_codes_avx512(codes: *const u8, weights: *const f32, len: usize) -> f32 {
    use std::arch::x86_64::*;
    let lane = |offset: usize| {
        _mm512_cvtepi32_ps(_mm512_cvtepu8_epi32(_mm_loadu_si128(
            codes.add(offset).cast(),
        )))
    };
    let mut acc = [_mm512_setzero_ps(); 4];
    let mut i = 0;
    while i + 64 <= len {
        for (k, acc) in acc.iter_mut().enumerate() {
            let offset = i + 16 * k;
            *acc = _mm512_fmadd_ps(lane(offset), _mm512_loadu_ps(weights.add(offset)), *acc);
        }
        i += 64;
    }
    while i + 16 <= len {
        acc[0] = _mm512_fmadd_ps(lane(i), _mm512_loadu_ps(weights.add(i)), acc[0]);
        i += 16;
    }
    let sum = _mm512_add_ps(_mm512_add_ps(acc[0], acc[1]), _mm512_add_ps(acc[2], acc[3]));
    let mut total = _mm512_reduce_add_ps(sum);
    while i < len {
        total += f32::from(*codes.add(i)) * *weights.add(i);
        i += 1;
    }
    total
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn weighted_codes_avx2(codes: *const u8, weights: *const f32, len: usize) -> f32 {
    use std::arch::x86_64::*;
    let lane = |offset: usize| {
        _mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(_mm_loadl_epi64(
            codes.add(offset).cast(),
        )))
    };
    let mut acc = [_mm256_setzero_ps(); 4];
    let mut i = 0;
    while i + 32 <= len {
        for (k, acc) in acc.iter_mut().enumerate() {
            let offset = i + 8 * k;
            *acc = _mm256_fmadd_ps(lane(offset), _mm256_loadu_ps(weights.add(offset)), *acc);
        }
        i += 32;
    }
    while i + 8 <= len {
        acc[0] = _mm256_fmadd_ps(lane(i), _mm256_loadu_ps(weights.add(i)), acc[0]);
        i += 8;
    }
    let sum = _mm256_add_ps(_mm256_add_ps(acc[0], acc[1]), _mm256_add_ps(acc[2], acc[3]));
    let half = _mm_add_ps(_mm256_castps256_ps128(sum), _mm256_extractf128_ps(sum, 1));
    let pair = _mm_add_ps(half, _mm_movehl_ps(half, half));
    let mut total = _mm_cvtss_f32(_mm_add_ss(pair, _mm_shuffle_ps(pair, pair, 1)));
    while i < len {
        total += f32::from(*codes.add(i)) * *weights.add(i);
        i += 1;
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_and_bit_dots_preserve_expanded_scores_across_kernels() {
        for dimension in [
            1usize, 7, 8, 15, 16, 17, 31, 32, 33, 63, 65, 768, 769, 1023, 1024,
        ] {
            for kernel in CodeKernel::supported() {
                for prefix in 0..8 {
                    let packed: [Vec<u8>; 4] = std::array::from_fn(|j| {
                        (0..prefix + dimension.div_ceil(2))
                            .map(|i| (i * 71 + j * 29) as u8)
                            .collect()
                    });
                    let rows = packed.each_ref().map(|r| &r[prefix..]);
                    for magnitude in [1e-30, 1., 1e30] {
                        let weights: Vec<_> = (0..dimension)
                            .map(|i| ((i * 73 % 127) as f64 - 63.) * magnitude)
                            .collect();
                        let Some(query) = CodeWeights::with_kernel(&weights, kernel) else {
                            continue;
                        };
                        let actual = query.dot_packed(rows, dimension).unwrap();
                        let bits = query.dot_bits(rows, dimension).unwrap();
                        for j in 0..4 {
                            let expanded: Vec<_> = (0..dimension)
                                .map(|i| ((rows[j][i / 2] >> ((i % 2) * 4)) & 15) * 17)
                                .collect();
                            assert_eq!(
                                actual[j].to_bits(),
                                (query.dot(&expanded) / 17.).to_bits(),
                                "packed {kernel:?} d={dimension} prefix={prefix}"
                            );
                            assert_eq!(
                                query.dot_packed([rows[j]], dimension).unwrap()[0].to_bits(),
                                actual[j].to_bits()
                            );
                            let expanded: Vec<_> = (0..dimension)
                                .map(|i| {
                                    if rows[j][i / 8] & (1 << (i % 8)) != 0 {
                                        255
                                    } else {
                                        0
                                    }
                                })
                                .collect();
                            assert_eq!(
                                bits[j].to_bits(),
                                query.dot(&expanded).to_bits(),
                                "bits {kernel:?} d={dimension} prefix={prefix}"
                            );
                            assert_eq!(
                                query.dot_bits([rows[j]], dimension).unwrap()[0].to_bits(),
                                bits[j].to_bits()
                            );
                        }
                    }
                }
            }
        }
    }
    #[test]
    fn packed_dot_rescaling_preserves_sums_wider_than_i32() {
        let codes = [u8::MAX; 512];
        for sign in [-1., 1.] {
            for kernel in CodeKernel::supported() {
                let weights = CodeWeights::with_kernel(&[sign; 1024], kernel).unwrap();
                let expanded = weights.dot(&[u8::MAX; 1024]);
                assert_eq!(weights.dot_bits([&codes], 1024), Some([expanded]));
                assert_eq!(weights.dot_packed([&codes], 1024), Some([expanded / 17.]));
            }
        }
    }

    use crate::engine::vector::distance::{typed_ordering_distance, PreparedF32Distance};
    use crate::vector::VectorValue;

    #[test]
    fn construction_codes_preserve_axis_weights_and_metric_on_simd_tails() {
        for metric in [Metric::L2, Metric::Cosine, Metric::Dot] {
            for dim in [1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 129, 768] {
                let lows: Vec<_> = (0..dim).map(|i| -0.1 * (i % 5 + 1) as f64).collect();
                let highs: Vec<_> = lows
                    .iter()
                    .enumerate()
                    .map(|(i, &x)| x + 0.01 * (i % 11 + 1) as f64)
                    .collect();
                let codec = ScanCodec::from_ranges(metric, &lows, &highs).unwrap();
                let mut a = vec![0; codec.record_len()];
                let mut b = a.clone();
                for i in 0..dim {
                    a[RECORD_HEADER + i] = (i * 71 % 256) as u8;
                    b[RECORD_HEADER + i] = (i * 37 + 19) as u8;
                }
                let expected =
                    codec.construction_distance_scalar(&a[RECORD_HEADER..], &b[RECORD_HEADER..]);
                let actual = codec.construction_distance(&a, &b);
                assert!(
                    (actual - expected).abs() <= 1e-5 * expected.abs().max(1e-10),
                    "metric={metric:?} dim={dim} actual={actual} expected={expected}"
                );
                assert_eq!(actual, codec.construction_distance(&b, &a));
            }
        }
    }

    #[test]
    fn construction_extreme_scales_use_wide_arithmetic() {
        for scale in [1e-25, 1e25] {
            let codec = ScanCodec::from_ranges(Metric::L2, &[0.0], &[scale]).unwrap();
            let mut a = vec![0; codec.record_len()];
            let mut b = a.clone();
            a[RECORD_HEADER] = 1;
            b[RECORD_HEADER] = 255;
            let actual = codec.construction_distance(&a, &b);
            let expected =
                codec.construction_distance_scalar(&a[RECORD_HEADER..], &b[RECORD_HEADER..]);
            assert_eq!(actual, expected);
            assert!(actual.is_finite() && actual > 0.0);
        }
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> f64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 11) as f64 / (1u64 << 53) as f64
        }
        fn vector(&mut self, dim: usize, center: f64, spread: f64) -> Vec<f32> {
            (0..dim)
                .map(|_| (center + spread * (self.next() - 0.5)) as f32)
                .collect()
        }
    }

    fn value(values: &[f32], datatype: VectorDataType) -> VectorValue {
        let dense = super::super::codec::from_f32(values);
        match datatype {
            VectorDataType::Float32 => dense,
            other => super::super::codec::convert_value(&dense, other, None).unwrap(),
        }
    }

    #[test]
    #[cfg(target_arch = "aarch64")]
    fn neon_integer_products_are_exact_across_signed_bytes_tails_and_blocks() {
        if CodeKernel::detected() != CodeKernel::NeonDot {
            return;
        }
        for len in [1, 15, 16, 17, 768, 1023, 1024, 1025, 4099, 16384] {
            let weights: Vec<i16> = (0..len + 3)
                .map(|i| {
                    [
                        -32767, -32768, -257, -256, -129, -128, -1, 0, 1, 127, 128, 255, 256, 32767,
                    ][i % 14]
                })
                .collect();
            let codes: Vec<u8> = (0..len + 3)
                .map(|i| [0, 1, 127, 128, 254, 255][i % 6])
                .collect();
            for offset in [0, 1, 3] {
                let w = &weights[offset..offset + len];
                let c = &codes[offset..offset + len];
                let expected: i64 = w
                    .iter()
                    .zip(c)
                    .map(|(&w, &c)| i64::from(w) * i64::from(c))
                    .sum();
                let bias = w.iter().map(|&w| i64::from(w >> 8) * 32768).sum();
                // SAFETY: runtime dispatch proved dotprod support.
                let actual = unsafe { integer_codes_neon(c, w, bias) };
                assert_eq!(actual, expected, "len={len} offset={offset}");
            }
        }
    }

    #[cfg(target_arch = "aarch64")]
    #[test]
    fn mixed_byte_dots_match_full_i64_at_tails_and_widenings() {
        if !std::arch::is_aarch64_feature_detected!("i8mm")
            || !std::arch::is_aarch64_feature_detected!("dotprod")
        {
            return;
        }
        for n in [15, 16, 17, 768, 16383, 16384, 16385, 65536] {
            let weights: Vec<_> = (0..n)
                .map(|i| [i16::MIN, i16::MAX, -129, 0, 255][i % 5])
                .collect();
            let codes: [Vec<u8>; 4] = std::array::from_fn(|j| {
                (0..n + 1)
                    .map(|i| [0, 128, 255, 129, 1][(i + j) % 5])
                    .collect()
            });
            let packed = pack_mixed_weights(&weights);
            for count in [n, n - 1, n / 2] {
                let rows = codes.each_ref().map(|v| &v[1..1 + count]);
                let want: [i64; 4] = rows.map(|r| {
                    r.iter()
                        .zip(&weights)
                        .map(|(&c, &w)| i64::from(c) * i64::from(w))
                        .sum()
                });
                // SAFETY: the runtime supports I8MM and dotprod.
                assert_eq!(unsafe { integer_codes_mixed(rows, &packed) }, want);
            }
        }
    }

    #[test]
    fn code_weights_match_f64_reference_within_their_error_for_every_kernel() {
        let mut rng = Rng(0x5eed);
        for len in [
            1usize, 7, 8, 15, 16, 17, 31, 32, 63, 64, 65, 127, 768, 1537, 4099,
        ] {
            let codes: Vec<u8> = (0..len + 3).map(|_| (rng.next() * 256.0) as u8).collect();
            let weights: Vec<f64> = (0..len + 3).map(|_| (rng.next() - 0.5) * 1e-2).collect();
            for start in [0usize, 1, 3] {
                let (codes, weights) = (&codes[start..start + len], &weights[start..start + len]);
                let exact: f64 = codes
                    .iter()
                    .zip(weights)
                    .map(|(&c, &w)| f64::from(c) * w)
                    .sum();
                for kernel in CodeKernel::supported() {
                    let prepared = CodeWeights::with_kernel(weights, kernel).unwrap();
                    let got = prepared.dot(codes);
                    assert!(
                        (got - exact).abs() <= prepared.error(),
                        "{kernel:?} len={len} start={start}: {got} vs {exact} ± {}",
                        prepared.error()
                    );
                    assert!(
                        prepared.error()
                            < 1e-4 * weights.iter().map(|w| w.abs()).sum::<f64>() * LEVELS
                    );
                }
            }
        }
        // Extreme codes saturate every lane of the integer kernel.
        let codes = vec![255u8; 16384];
        let weights = vec![-1.0f64; 16384];
        for kernel in CodeKernel::supported() {
            let prepared = CodeWeights::with_kernel(&weights, kernel).unwrap();
            let got = prepared.dot(&codes);
            assert!(
                (got + 255.0 * 16384.0).abs() <= prepared.error() + 1e-6,
                "{kernel:?} {got}"
            );
        }
    }

    /// Bounds enclose the distance the production exact scorers compute,
    /// including clamped outliers, rows far outside the trained range and
    /// near-duplicates of the query.
    #[test]
    fn bounds_enclose_exact_scores_for_every_metric_datatype_and_isa() {
        let dim = 96;
        for metric in [Metric::Cosine, Metric::L2, Metric::Dot] {
            for datatype in [
                VectorDataType::Float32,
                VectorDataType::Float16,
                VectorDataType::BFloat16,
            ] {
                let mut rng = Rng(0x1234 + metric.as_u8() as u64);
                let to_type = |v: Vec<f32>| super::super::codec::to_f32(&value(&v, datatype));
                let sample: Vec<Vec<f32>> = (0..200)
                    .map(|_| to_type(rng.vector(dim, 0.2, 2.0)))
                    .collect();
                let codec =
                    ScanCodec::train(dim, metric, sample.iter().map(Vec::as_slice)).unwrap();
                let mut rows: Vec<Vec<f32>> = (0..300)
                    .map(|_| to_type(rng.vector(dim, 0.2, 2.0)))
                    .collect();
                rows.push(to_type(rng.vector(dim, 30.0, 80.0))); // far outside the range
                rows.push(to_type(rng.vector(dim, -0.1, 1e-3)));
                let queries: Vec<Vec<f32>> = (0..12)
                    .map(|i| {
                        if i < 3 {
                            rows[i].clone() // the row itself
                        } else {
                            to_type(rng.vector(dim, 0.1, 3.0))
                        }
                    })
                    .collect();
                let mut record = vec![0u8; codec.record_len()];
                let mut widths = Vec::new();
                for query in &queries {
                    let query_value = value(query, datatype);
                    let exact = (datatype == VectorDataType::Float32)
                        .then(|| PreparedF32Distance::new(query, metric));
                    for kernel in CodeKernel::supported() {
                        let prepared = ScanQuery::with_kernel(&codec, query, kernel).unwrap();
                        for (index, row) in rows.iter().enumerate() {
                            assert!(codec.encode(row, &mut record));
                            let (low, high) = prepared.bounds(&record);
                            let row_value = value(row, datatype);
                            let mut scores =
                                vec![typed_ordering_distance(&query_value, &row_value, metric)
                                    .unwrap()];
                            if let Some(exact) = &exact {
                                scores.push(exact.score_bytes(&row_value.payload));
                            }
                            for score in scores {
                                assert!(
                                    low <= score && score <= high,
                                    "{metric:?} {datatype:?} {kernel:?}: {low} <= {score} <= {high}"
                                );
                            }
                            if index < 300 && metric == Metric::Cosine {
                                widths.push(high - low);
                            }
                        }
                    }
                }
                // Rows from the training distribution get tight intervals (a
                // few rows outside the sampled ranges are clamped and wider).
                if metric == Metric::Cosine {
                    widths.sort_by(f64::total_cmp);
                    let median = widths[widths.len() / 2];
                    assert!(median < 0.02, "{datatype:?} median width {median}");
                }
            }
        }
    }

    #[test]
    fn codec_round_trips_and_rejects_unbounded_rows() {
        let mut rng = Rng(9);
        let sample: Vec<Vec<f32>> = (0..64).map(|_| rng.vector(32, 0.0, 1.0)).collect();
        let codec = ScanCodec::train(32, Metric::Cosine, sample.iter().map(Vec::as_slice)).unwrap();
        assert_eq!(ScanCodec::deserialize(&codec.serialize()).unwrap(), codec);
        assert!(ScanCodec::deserialize(&codec.serialize()[1..]).is_err());
        let mut record = vec![0u8; codec.record_len()];
        assert!(!codec.encode(&[0.0; 32], &mut record), "zero COSINE row");
        let mut infinite = sample[0].clone();
        infinite[3] = f32::INFINITY;
        assert!(!codec.encode(&infinite, &mut record));
        assert!(ScanQuery::new(&codec, &[0.0; 32]).is_none());
        assert!(ScanCodec::train(32, Metric::Cosine, [[0.0f32; 32].as_slice()]).is_none());
        // Constant dimensions code exactly.
        let flat = vec![vec![0.5f32; 32]; 4];
        let codec = ScanCodec::train(32, Metric::L2, flat.iter().map(Vec::as_slice)).unwrap();
        assert!(codec.encode(&flat[0], &mut record));
        assert_eq!(f32::from_le_bytes(record[..4].try_into().unwrap()), 0.0);
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn split_byte_weights_match_wide_products_for_full_and_partial_rows() {
        if CodeKernel::detected() != CodeKernel::Vnni {
            return;
        }
        for dim in [64, 65, 127, 128, 769, 32768] {
            for high in [i16::MAX, i16::MIN] {
                let weights: Vec<_> = (0..dim)
                    .map(|i| if i % 7 == 0 { -1 } else { high })
                    .collect();
                let mut packed = weights.clone();
                let bias = split_byte_weights(&mut packed);
                let codes: [Vec<u8>; 4] = std::array::from_fn(|j| {
                    (0..=dim)
                        .map(|i| if j == 0 { 255 } else { (i * j) as u8 })
                        .collect()
                });
                for count in [0, 63, dim - 1, dim] {
                    let rows = codes.each_ref().map(|r| &r[1..1 + count]);
                    let expected = rows.map(|r| {
                        weights
                            .iter()
                            .zip(r)
                            .map(|(&w, &c)| i64::from(w) * i64::from(c))
                            .sum::<i64>()
                    });
                    // SAFETY: runtime dispatch above and the matching packed query.
                    assert_eq!(unsafe { byte_weight_dots(rows, &packed, bias) }, expected);
                }
            }
        }
    }

    #[test]
    fn batch_dots_match_single_rows_for_every_kernel() {
        let mut rng = Rng(0xba7c4);
        for len in [1usize, 31, 32, 33, 768, 1024, 1056, 2049] {
            let weights: Vec<f64> = (0..len).map(|_| (rng.next() - 0.5) * 1e-2).collect();
            let rows: Vec<Vec<u8>> = (0..8)
                .map(|_| (0..len + 1).map(|_| (rng.next() * 256.0) as u8).collect())
                .collect();
            for kernel in CodeKernel::supported() {
                let prepared = CodeWeights::with_kernel(&weights, kernel).unwrap();
                // Unaligned starts exercise unaligned loads.
                let batch: [f64; 8] = prepared.dot_batch(std::array::from_fn(|j| &rows[j][1..]));
                let first: [f64; 4] = prepared.dot_batch(std::array::from_fn(|j| &rows[j][1..]));
                assert_eq!(&batch[..4], &first);
                for j in 0..8 {
                    assert_eq!(
                        batch[j].to_bits(),
                        prepared.dot(&rows[j][1..]).to_bits(),
                        "{kernel:?} len={len} row={j}"
                    );
                }
            }
        }
    }

    /// Navigation estimates lie inside the strict bounds, so mixing them with
    /// exact scores in one candidate heap never needs a rescaling.
    #[test]
    fn estimates_lie_within_bounds_for_clipped_ranges() {
        let dim = 64;
        for metric in [Metric::Cosine, Metric::L2, Metric::Dot] {
            let mut rng = Rng(0xe57 + metric.as_u8() as u64);
            let rows: Vec<Vec<f32>> = (0..200).map(|_| rng.vector(dim, 0.1, 2.0)).collect();
            // Ranges deliberately narrower than the data clamp some values.
            let (mut low, mut high) = (vec![-0.4f64; dim], vec![0.5f64; dim]);
            if metric == Metric::Cosine {
                low.fill(-0.15);
                high.fill(0.2);
            }
            low[3] = 0.0;
            high[3] = 0.0; // a constant dimension
            let codec = ScanCodec::from_ranges(metric, &low, &high).unwrap();
            let limit = codec.exact_residual_limit();
            assert!(limit.is_finite() && limit > 0.0);
            let mut records = vec![vec![0u8; codec.record_len()]; rows.len()];
            for (row, record) in rows.iter().zip(&mut records) {
                assert!(codec.encode(row, record));
            }
            for query in rows.iter().take(8) {
                for kernel in CodeKernel::supported() {
                    let prepared = ScanQuery::with_kernel(&codec, query, kernel).unwrap();
                    for group in records.chunks_exact(4) {
                        let batch =
                            prepared.estimate_batch4(std::array::from_fn(|j| group[j].as_slice()));
                        for (record, estimate) in group.iter().zip(batch) {
                            assert_eq!(estimate.to_bits(), prepared.estimate(record).to_bits());
                            let (lo, hi) = prepared.bounds(record);
                            assert!(lo <= estimate && estimate <= hi, "{metric:?} {kernel:?}");
                        }
                    }
                }
            }
        }
        assert!(ScanCodec::from_ranges(Metric::Cosine, &[0.0], &[f64::NAN]).is_none());
        assert!(ScanCodec::from_ranges(Metric::Hamming, &[0.0], &[1.0]).is_none());
        assert!(ScanCodec::from_ranges(Metric::L2, &[], &[]).is_none());
    }

    #[test]
    fn eligibility_requires_a_compressible_numeric_shape() {
        assert!(eligible(VectorDataType::Float32, 768, Metric::Cosine));
        assert!(eligible(VectorDataType::Float16, 64, Metric::L2));
        assert!(!eligible(VectorDataType::Float16, 8, Metric::L2));
        assert!(!eligible(VectorDataType::Int8, 768, Metric::Dot));
        assert!(!eligible(VectorDataType::Binary, 768, Metric::Hamming));
        assert!(!eligible(VectorDataType::Float32, 768, Metric::Hamming));
    }
}
