//! Shared compressed payloads and asymmetric scoring for native ANN indexes.
use super::{codec, distance::Metric};
use crate::engine::executor::mem_budget::{ControlledMemoryCategory, ControlledMemoryCharge};
use crate::{
    storage::{vector_config::QuantizationConfig, VectorIndexFile},
    types::QueryError,
    vector::{VectorDataType, VectorValue},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Serialize, Deserialize)]
struct Model {
    version: u32,
    config: QuantizationConfig,
    datatype: VectorDataType,
    dimension: u32,
    metric: u8,
    trained_rows: usize,
    low: Vec<f64>,
    high: Vec<f64>,
    scale: Vec<f64>,
    centers: Vec<Vec<f64>>,
    offsets: Vec<usize>,
}
#[derive(Debug)]
pub(crate) struct Quantizer {
    model: Model,
    pq_centers: Vec<PqSearch>,
    _charge: ControlledMemoryCharge,
}
#[derive(Debug)]
pub(crate) struct Trainer {
    config: QuantizationConfig,
    datatype: VectorDataType,
    dimension: u32,
    metric: Metric,
    count: usize,
    low: Vec<f64>,
    high: Vec<f64>,
    mean: Vec<f64>,
    sample: Vec<Vec<f64>>,
    random: u64,
    charge: ControlledMemoryCharge,
}
fn dense(value: &VectorValue, metric: Metric) -> Vec<f64> {
    // Dispatch the common typed payload once, rather than once per coordinate.
    // Keep the generic decoder for malformed internal values and other types.
    let mut values: Vec<_> = if value.datatype == VectorDataType::Float32
        && value.payload.len() == value.dimension as usize * 4
    {
        value
            .payload
            .chunks_exact(4)
            .map(|v| f64::from(f32::from_le_bytes(v.try_into().unwrap())))
            .collect()
    } else {
        (0..value.dimension as usize)
            .map(|i| value.element(i))
            .collect()
    };
    if metric == Metric::Cosine {
        let norm = values.iter().map(|x| x * x).sum::<f64>().sqrt();
        if norm > 0.0 {
            for v in &mut values {
                *v /= norm;
            }
        }
    }
    values
}
fn norm2(values: &[f64]) -> f64 {
    values.iter().map(|v| v * v).sum()
}
fn nibble(code: &[u8], i: usize) -> usize {
    ((code[i / 2] >> ((i % 2) * 4)) & 15) as usize
}
fn put_nibble(code: &mut [u8], i: usize, v: usize) {
    code[i / 2] |= (v as u8) << ((i % 2) * 4);
}
impl Trainer {
    pub(crate) fn new(
        config: QuantizationConfig,
        datatype: VectorDataType,
        dimension: u32,
        metric: Metric,
    ) -> Result<Self, QueryError> {
        if dimension == 0
            || dimension > datatype.max_dimension()
            || datatype == VectorDataType::Binary
            || !matches!(metric, Metric::L2 | Metric::Cosine | Metric::Dot)
        {
            return Err(codec::vector_err(
                "quantization requires a fixed numeric VECTOR and numeric metric",
            ));
        }
        if let QuantizationConfig::Pq {
            m,
            bits,
            train_samples,
            iterations,
        } = config
        {
            let parts = m.unwrap_or(dimension.div_ceil(8));
            if parts == 0
                || parts > dimension
                || !matches!(bits, 4 | 8)
                || train_samples < (1u32 << bits)
                || train_samples > 1_048_576
                || !(1..=1000).contains(&iterations)
            {
                return Err(codec::vector_err(
                    "invalid PQ training configuration for vector dimension",
                ));
            }
        }
        let charge = ControlledMemoryCharge::try_new_recoverable(
            ControlledMemoryCategory::StorageScratch,
            dimension as usize * 32,
        )?;
        Ok(Self {
            config,
            datatype,
            dimension,
            metric,
            count: 0,
            low: vec![f64::INFINITY; dimension as usize],
            high: vec![f64::NEG_INFINITY; dimension as usize],
            mean: vec![0.0; dimension as usize],
            sample: Vec::new(),
            random: 0x9173_abcd_5531_0001,
            charge,
        })
    }
    pub(crate) fn observe(&mut self, value: &VectorValue) -> Result<(), QueryError> {
        crate::engine::cancel::check_cancelled()?;
        if let QuantizationConfig::Pq { train_samples, .. } = self.config {
            if self.sample.len() == train_samples as usize {
                let mut random = self.random;
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                if random % (self.count as u64 + 1) >= u64::from(train_samples) {
                    // Reservoir misses need validation, not allocation and
                    // normalization of coordinates that training never reads.
                    let finite = if value.datatype == VectorDataType::Float32
                        && value.payload.len() == value.dimension as usize * 4
                    {
                        codec::finite_float32_payload(&value.payload)
                    } else {
                        (0..value.dimension as usize).all(|i| value.element(i).is_finite())
                    };
                    if !finite {
                        return Err(codec::vector_err("non-finite quantizer input"));
                    }
                    self.random = random;
                    self.count += 1;
                    return Ok(());
                }
            }
        }
        self.observe_materialized(value)
    }

    fn observe_materialized(&mut self, value: &VectorValue) -> Result<(), QueryError> {
        let values = dense(value, self.metric);
        if values.iter().any(|v| !v.is_finite()) {
            return Err(codec::vector_err("non-finite quantizer input"));
        }
        self.count += 1;
        match self.config {
            QuantizationConfig::Sq8 | QuantizationConfig::Sq4 => {
                for (i, &x) in values.iter().enumerate() {
                    self.low[i] = self.low[i].min(x);
                    self.high[i] = self.high[i].max(x);
                }
            }
            QuantizationConfig::Bq => {
                let inverse_count = 1.0 / self.count as f64;
                for (i, &x) in values.iter().enumerate() {
                    self.mean[i] += (x - self.mean[i]) * inverse_count;
                }
            }
            _ => {}
        }
        if let QuantizationConfig::Pq { train_samples, .. } = self.config {
            let limit = train_samples as usize;
            if self.sample.len() < limit {
                self.charge.try_grow_recoverable(values.len() * 8 + 32)?;
                self.sample.push(values);
            } else {
                self.random ^= self.random << 13;
                self.random ^= self.random >> 7;
                self.random ^= self.random << 17;
                let slot = (self.random % self.count as u64) as usize;
                if slot < limit {
                    self.sample[slot] = values;
                }
            }
        }
        Ok(())
    }
    pub(crate) fn finish(self) -> Result<Option<Arc<Quantizer>>, QueryError> {
        if self.count == 0 {
            return Ok(None);
        }
        let mut model = Model {
            version: 2,
            config: self.config.clone(),
            datatype: self.datatype,
            dimension: self.dimension,
            metric: self.metric.as_u8(),
            trained_rows: self.count,
            low: Vec::new(),
            high: Vec::new(),
            scale: Vec::new(),
            centers: Vec::new(),
            offsets: Vec::new(),
        };
        let mut model_charge =
            ControlledMemoryCharge::try_new_recoverable(ControlledMemoryCategory::DerivedCache, 0)?;
        match self.config {
            QuantizationConfig::Sq8 | QuantizationConfig::Sq4 => {
                model_charge.try_grow_recoverable(self.dimension as usize * 24)?;
                let levels = if matches!(self.config, QuantizationConfig::Sq8) {
                    255.0
                } else {
                    15.0
                };
                model.scale = self
                    .low
                    .iter()
                    .zip(&self.high)
                    .map(|(lo, hi)| (hi - lo) / levels)
                    .collect();
                model.low = self.low;
                model.high = self.high;
            }
            QuantizationConfig::Bq => {
                model_charge.try_grow_recoverable(self.dimension as usize * 8)?;
                model.low = self.mean;
            }
            QuantizationConfig::Pq {
                m,
                bits,
                iterations,
                ..
            } => {
                let k = 1usize << bits;
                if self.count < k {
                    return Ok(None);
                }
                let parts = m.unwrap_or(self.dimension.div_ceil(8)) as usize;
                let d = self.dimension as usize;
                model_charge.try_grow_recoverable(
                    k.saturating_mul(d).saturating_mul(8) + (parts + 1) * 8 + parts * 24,
                )?;
                let mut threads = crate::util::thread_spawn::available_parallelism()
                    .map_or(1, |n| n.get())
                    .min(parts)
                    .min(16);
                let base_scratch =
                    self.sample.len() * 8 + k * d.div_ceil(parts) * 32 + k * 16 + 1024 * 1024;
                let row_scratch = self.sample.len() * d.div_ceil(parts) * 8;
                // Cache-friendly subspace copies are optional. Under pressure,
                // reduce concurrency, then train directly from the shared sample.
                let (compact_rows, _scratch) = loop {
                    if let Ok(charge) = ControlledMemoryCharge::try_new_recoverable(
                        ControlledMemoryCategory::StorageScratch,
                        threads * (base_scratch + row_scratch),
                    ) {
                        break (true, charge);
                    }
                    if threads > 1 {
                        threads = threads.div_ceil(2);
                        continue;
                    }
                    break (
                        false,
                        ControlledMemoryCharge::try_new_recoverable(
                            ControlledMemoryCategory::StorageScratch,
                            base_scratch,
                        )?,
                    );
                };
                model.offsets = Vec::with_capacity(parts + 1);
                model.offsets.push(0);
                for part in 0..parts {
                    model
                        .offsets
                        .push(model.offsets[part] + d / parts + usize::from(part < d % parts));
                }
                model.centers = vec![Vec::new(); parts];
                let cancellation = crate::engine::cancel::CancellationSnapshot::capture();
                crate::util::thread_spawn::scope(|scope| -> Result<(), QueryError> {
                    let mut handles = Vec::new();
                    for (chunk, output) in model
                        .centers
                        .chunks_mut(parts.div_ceil(threads))
                        .enumerate()
                    {
                        let sample = &self.sample;
                        let offsets = &model.offsets;
                        let cancellation = &cancellation;
                        handles.push(scope.spawn(move || -> Result<(), QueryError> {
                            let _scope = cancellation.enter();
                            for (local, centers) in output.iter_mut().enumerate() {
                                let part = chunk * parts.div_ceil(threads) + local;
                                *centers = train_pq_part(
                                    sample,
                                    offsets[part],
                                    offsets[part + 1],
                                    k,
                                    iterations,
                                    compact_rows,
                                )?;
                            }
                            Ok(())
                        }));
                    }
                    for handle in handles {
                        handle
                            .join()
                            .map_err(|_| codec::vector_err("PQ training worker panicked"))??;
                    }
                    Ok(())
                })?;
            }
            QuantizationConfig::None => return Ok(None),
        }
        Ok(Some(Quantizer::from_model(model, model_charge)?))
    }
}

// Eight independent centers retain coordinate summation order while allowing
// SIMD across centers. The persisted model remains in its canonical row layout.
fn transpose_pq_centers(centers: &[f64], width: usize) -> Vec<f64> {
    let mut blocked = Vec::with_capacity(centers.len());
    for block in centers.chunks_exact(width * 8) {
        for dim in 0..width {
            for center in 0..8 {
                blocked.push(block[center * width + dim]);
            }
        }
    }
    blocked
}

fn nearest_pq_center(values: &[f64], centers: &[f64]) -> (f64, usize) {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: runtime dispatch checks the required CPU feature.
        return unsafe { nearest_pq_center_avx2(values, centers) };
    }
    nearest_pq_center_portable(values, centers)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn nearest_pq_center_avx2(values: &[f64], centers: &[f64]) -> (f64, usize) {
    nearest_pq_center_portable(values, centers)
}

#[inline(always)]
fn nearest_pq_center_portable(values: &[f64], centers: &[f64]) -> (f64, usize) {
    let mut best = (f64::INFINITY, 0);
    for (block, centers) in centers.chunks_exact(values.len() * 8).enumerate() {
        let mut distances = [0.0; 8];
        for (&x, coordinates) in values.iter().zip(centers.chunks_exact(8)) {
            for lane in 0..8 {
                let delta = x - coordinates[lane];
                distances[lane] += delta * delta;
            }
        }
        for (lane, distance) in distances.into_iter().enumerate() {
            if distance < best.0 {
                best = (distance, block * 8 + lane);
            }
        }
    }
    best
}

#[derive(Debug)]
struct PqSearch {
    exact: Vec<f64>,
    narrow: Vec<f32>,
    norms: Vec<f64>,
    max_norm: f64,
}

impl PqSearch {
    fn new(centers: &[f64], width: usize) -> Self {
        let exact = transpose_pq_centers(centers, width);
        let norms: Vec<_> = centers.chunks_exact(width).map(norm2).collect();
        let max_norm = norms.iter().copied().fold(0., f64::max);
        let narrow = if width <= 32 && max_norm.is_finite() {
            exact.iter().map(|&x| x as f32).collect()
        } else {
            Vec::new()
        };
        Self {
            exact,
            narrow,
            norms,
            max_norm,
        }
    }

    fn append_lut(&self, values: &[f64], metric: Metric, out: &mut Vec<f64>) {
        for centers in self.exact.chunks_exact(values.len() * 8) {
            let mut scores = [0.; 8];
            for (&x, coordinates) in values.iter().zip(centers.chunks_exact(8)) {
                for lane in 0..8 {
                    scores[lane] += if metric == Metric::L2 {
                        (x - coordinates[lane]).powi(2)
                    } else {
                        x * coordinates[lane]
                    };
                }
            }
            out.extend(scores);
        }
    }

    fn append_navigation_lut(&self, values: &[f64], scale: f64, out: &mut Vec<i16>) {
        let inverse_scale = scale.recip();
        let mut query = [0f32; 32];
        for (dst, &value) in query.iter_mut().zip(values) {
            *dst = value as f32;
        }
        for centers in self.narrow.chunks_exact(values.len() * 8) {
            let mut scores = [0f32; 8];
            for (&x, coordinates) in query[..values.len()].iter().zip(centers.chunks_exact(8)) {
                for lane in 0..8 {
                    scores[lane] += x * coordinates[lane];
                }
            }
            out.extend(scores.map(|score| {
                (f64::from(score) * inverse_scale)
                    .round_ties_even()
                    .clamp(-32767., 32767.) as i16
            }));
        }
    }

    /// Screen centers in f32 and refine every possible winner in f64.
    /// The guard covers narrowing, squared-distance reduction, underflow and
    /// the canonical f64 scorer. No approximate assignment is published.
    fn nearest(&self, values: &[f64]) -> (f64, usize) {
        let magnitude = norm2(values) + self.max_norm;
        if self.narrow.is_empty()
            || !magnitude.is_finite()
            || magnitude > f64::from(f32::MAX) / 16.
            || magnitude < f64::from(f32::MIN_POSITIVE)
        {
            return nearest_pq_center(values, &self.exact);
        }
        let mut distances = [0f32; 256];
        let count = self.narrow.len() / values.len();
        if count > distances.len() {
            return nearest_pq_center(values, &self.exact);
        }
        // Narrow each query coordinate once, shared by all center blocks.
        let mut query = [0f32; 32];
        for (dst, &value) in query.iter_mut().zip(values) {
            *dst = value as f32;
        }
        pq_distances_f32(
            &query[..values.len()],
            &self.narrow,
            &mut distances[..count],
        );
        let mut minima = [f32::INFINITY; 8];
        let mut blocks = distances[..count].chunks_exact(8);
        for block in blocks.by_ref() {
            for lane in 0..8 {
                minima[lane] = minima[lane].min(block[lane]);
            }
        }
        let minimum = minima
            .into_iter()
            .chain(blocks.remainder().iter().copied())
            .fold(f32::INFINITY, f32::min);
        let error = 32. * (values.len() + 2) as f64 * f64::from(f32::EPSILON) * magnitude
            + (values.len() * 8) as f64 * f64::from(f32::MIN_POSITIVE);
        let threshold = f64::from(minimum) + 2. * error;
        let mut best = (f64::INFINITY, 0);
        for (i, &approx) in distances[..count].iter().enumerate() {
            if f64::from(approx) > threshold {
                continue;
            }
            let base = (i / 8) * values.len() * 8 + i % 8;
            let mut distance = 0.;
            for (j, &x) in values.iter().enumerate() {
                let delta = x - self.exact[base + j * 8];
                distance += delta * delta;
            }
            if distance < best.0 {
                best = (distance, i);
            }
        }
        best
    }
}

fn pq_distances_f32(values: &[f32], centers: &[f32], out: &mut [f32]) {
    for (centers, dst) in centers
        .chunks_exact(values.len() * 8)
        .zip(out.chunks_exact_mut(8))
    {
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is baseline on aarch64; every center/output chunk
        // contains eight elements and each load/store accesses four.
        unsafe {
            use std::arch::aarch64::*;
            let mut a = vdupq_n_f32(0.);
            let mut b = a;
            for (&x, row) in values.iter().zip(centers.chunks_exact(8)) {
                let x = vdupq_n_f32(x);
                let da = vsubq_f32(x, vld1q_f32(row.as_ptr()));
                let db = vsubq_f32(x, vld1q_f32(row.as_ptr().add(4)));
                a = vfmaq_f32(a, da, da);
                b = vfmaq_f32(b, db, db);
            }
            vst1q_f32(dst.as_mut_ptr(), a);
            vst1q_f32(dst.as_mut_ptr().add(4), b);
        }
        #[cfg(not(target_arch = "aarch64"))]
        {
            let mut sums = [0f32; 8];
            for (&x, row) in values.iter().zip(centers.chunks_exact(8)) {
                for lane in 0..8 {
                    let delta = x - row[lane];
                    sums[lane] += delta * delta;
                }
            }
            dst.copy_from_slice(&sums);
        }
    }
}

fn train_pq_part(
    sample: &[Vec<f64>],
    start: usize,
    end: usize,
    k: usize,
    iterations: u32,
    compact_rows: bool,
) -> Result<Vec<f64>, QueryError> {
    let width = end - start;
    let rows = compact_rows.then(|| {
        let mut rows = Vec::with_capacity(sample.len() * width);
        for row in sample {
            rows.extend_from_slice(&row[start..end]);
        }
        rows
    });
    let mut centers = Vec::with_capacity(k * width);
    for center in 0..k {
        centers.extend_from_slice(&sample[center * sample.len() / k][start..end]);
    }
    let mut assigned = vec![usize::MAX; sample.len()];
    let mut sums = vec![0.0; k * width];
    let mut counts = vec![0usize; k];
    for _ in 0..iterations {
        crate::engine::cancel::check_cancelled()?;
        let blocked = PqSearch::new(&centers, width);
        sums.fill(0.0);
        counts.fill(0);
        let mut changed = false;
        for (i, sample_row) in sample.iter().enumerate() {
            let row = rows.as_ref().map_or(&sample_row[start..end], |rows| {
                &rows[i * width..(i + 1) * width]
            });
            if i % 256 == 0 {
                crate::engine::cancel::check_cancelled()?;
            }
            let (_, best) = blocked.nearest(row);
            changed |= assigned[i] != best;
            assigned[i] = best;
            counts[best] += 1;
            for j in 0..width {
                sums[best * width + j] += row[j];
            }
        }
        for c in 0..k {
            if counts[c] > 0 {
                for j in 0..width {
                    centers[c * width + j] = sums[c * width + j] / counts[c] as f64;
                }
            }
        }
        if !changed {
            break;
        }
    }
    Ok(centers)
}

pub(crate) struct QuantQuery {
    values: Vec<f64>,
    norm2: f64,
    // Reconstruction norms belong to the immutable model, not each query.
    lut: Vec<f64>,
    bq_lut: Vec<f64>,
    center_dot: f64,
    sq_weights: Vec<f64>,
    /// `sq_weights` prepared for the list-scan code kernel, with the record
    /// length and metric `Quantizer::scan_score` checks on every row.
    sq_scan: Option<super::scan_codes::CodeWeights>,
    scan_record_len: usize,
    scan_metric: Metric,
    ann_navigation: bool,
    bq_scan: Option<super::scan_codes::CodeWeights>,
    bq_sum: f64,
    pq_scan: Vec<i16>,
    pq_error: f64,
    pq_scale: f64,
    cached_norms: bool,
    inverse_norm: f64,
    _charge: ControlledMemoryCharge,
}

pub(crate) struct QuantScanQuery {
    kernel: QuantScanKernel,
    error: f64,
    // Dot offset, reconstruction-space error norm and navigation dot error.
    norm_bound: Option<(f64, f64, f64)>,
    record_len: usize,
    code_len: usize,
    amplitude: Option<usize>,
    center: f64,
    query_norm: f64,
    _charge: ControlledMemoryCharge,
}
enum QuantScanKernel {
    Lookup(super::quantized_scan::FastLut),
    Dot(super::quantized_scan::ByteDot),
}

impl QuantScanQuery {
    pub(crate) fn direct_dot(&self) -> bool {
        matches!(self.kernel, QuantScanKernel::Dot(_))
    }
    pub(crate) fn bounds(&self, rows: &[&[u8]]) -> [(f64, f64); 16] {
        let mut bounds = [(f64::NEG_INFINITY, f64::INFINITY); 16];
        let mut norms = [0.; 16];
        let mut factors = [1.; 16];
        for (i, row) in rows.iter().enumerate() {
            if row.len() != self.record_len || row[0] != 0 {
                continue;
            }
            let norm = f64::from_le_bytes(row[1..9].try_into().unwrap());
            let factor = self.amplitude.map_or(1., |p| {
                f64::from_le_bytes(row[p..p + 8].try_into().unwrap())
            });
            if norm.is_normal() && norm > 0. && factor.is_finite() {
                norms[i] = norm;
                factors[i] = factor;
            }
        }
        let Some(dummy) = norms.iter().position(|&n| n > 0.) else {
            return bounds;
        };
        let codes = std::array::from_fn(|i| {
            let row = rows[if norms[i] > 0. { i } else { dummy }];
            &row[9..9 + self.code_len]
        });
        let dots = match &self.kernel {
            QuantScanKernel::Lookup(lut) => lut.dots(codes),
            QuantScanKernel::Dot(dot) => dot.dots(codes),
        };
        for i in 0..rows.len() {
            if norms[i] <= 0. {
                continue;
            }
            let factor = factors[i];
            let divisor = self.query_norm * norms[i].sqrt();
            let dot = self.center + factor * dots[i];
            let error = (factor.abs() * self.error
                + 1e-10 * (1. + self.center.abs() + (factor * dots[i]).abs()))
                / divisor;
            if !error.is_finite() {
                continue;
            }
            let distance = 1. - (dot / divisor).clamp(-1., 1.);
            bounds[i] = (distance - error, distance + error);
            if let Some((offset, residual, navigation_error)) = self.norm_bound {
                let centered_dot = dot + offset;
                let centered_distance = 1. - (centered_dot / divisor).clamp(-1., 1.);
                let centered_error = residual / self.query_norm
                    + (navigation_error + 1e-10 * (1. + self.center.abs() + centered_dot.abs()))
                        / divisor;
                bounds[i].0 = bounds[i].0.max(centered_distance - centered_error);
                bounds[i].1 = bounds[i].1.min(centered_distance + centered_error);
            }
        }
        bounds
    }
}
impl QuantQuery {
    #[inline]
    fn navigation_cosine(&self, dot: f64, norm: f64) -> f64 {
        let cosine = if self.cached_norms {
            dot * self.inverse_norm * norm
        } else {
            dot / (self.norm2 * norm).sqrt()
        };
        1. - cosine.clamp(-1., 1.)
    }
    /// A byte-pair dot can produce the canonical SQ8 scan score in one pass.
    pub(super) fn direct_byte_scores(&self) -> bool {
        #[cfg(target_arch = "x86_64")]
        if self.has_scan() {
            return self.sq_scan.as_ref().is_some_and(|w| w.has_split_bytes());
        }
        false
    }
    pub(crate) fn allocated_bytes(&self) -> usize {
        self._charge.bytes()
    }

    /// Whether `Quantizer::scan_score` has code-kernel weights for this query.
    pub(crate) fn has_scan(&self) -> bool {
        self.sq_scan.is_some() && self.scan_record_len == 9 + self.values.len()
    }
}
/// Independent reductions allow LLVM to vectorize byte-to-f64 scoring on
/// NEON/AVX without reassociating a serial IEEE sum or narrowing native values.
fn sq8_weighted_dot(code: &[u8], weights: &[f64]) -> f64 {
    #[cfg(target_arch = "x86_64")]
    if weights.len() >= 8 && code.len() == weights.len() && std::is_x86_feature_detected!("avx512f")
    {
        // SAFETY: dispatch enables AVX-512F and equal lengths bound every load.
        return unsafe { sq8_weighted_dot_avx512(code, weights) };
    }
    #[cfg(target_arch = "x86_64")]
    if weights.len() >= 8 && code.len() == weights.len() && std::is_x86_feature_detected!("avx2") {
        // SAFETY: dispatch enables AVX2 and equal lengths bound every load.
        return unsafe { sq8_weighted_dot_avx2(code, weights) };
    }
    #[cfg(target_arch = "aarch64")]
    {
        unsafe { sq8_weighted_dot_neon(code, weights) }
    }
    #[cfg(not(target_arch = "aarch64"))]
    {
        sq8_weighted_dot_portable(code, weights)
    }
}

fn sq8_weighted_dot_batch4(code: [&[u8]; 4], weights: &[f64]) -> [f64; 4] {
    #[cfg(target_arch = "x86_64")]
    if weights.len() >= 8
        && code.iter().all(|row| row.len() == weights.len())
        && std::is_x86_feature_detected!("avx512f")
    {
        // SAFETY: dispatch enables AVX-512F and all rows have complete weights.
        return unsafe { sq8_weighted_dot_batch4_avx512(code, weights) };
    }
    #[cfg(target_arch = "x86_64")]
    if weights.len() >= 8
        && code.iter().all(|row| row.len() == weights.len())
        && std::is_x86_feature_detected!("avx2")
    {
        // SAFETY: dispatch enables AVX2 and all rows have complete weights.
        return unsafe { sq8_weighted_dot_batch4_avx2(code, weights) };
    }
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: NEON is mandatory on aarch64; the helper bounds every load.
        unsafe { sq_weighted_dot_neon_batch::<false, 4>(code, weights) }
    }
    #[cfg(not(target_arch = "aarch64"))]
    code.map(|row| sq8_weighted_dot(row, weights))
}

/// The AVX2 kernels' eight f64 lanes in one zmm register: lane `j` still sums
/// elements `≡ j (mod 8)` with separate multiply and add, so the result is
/// bit-identical to the portable and AVX2 reductions at half the µops.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
unsafe fn sq8_weighted_dot_batch4_avx512(code: [&[u8]; 4], weights: &[f64]) -> [f64; 4] {
    use std::arch::x86_64::*;
    let mut sums = [_mm512_setzero_pd(); 4];
    let mut i = 0;
    while i + 8 <= weights.len() {
        let w = _mm512_loadu_pd(weights.as_ptr().add(i));
        for (sum, row) in sums.iter_mut().zip(code) {
            let packed = _mm_cvtsi64_si128(std::ptr::read_unaligned(row.as_ptr().add(i).cast()));
            let values = _mm512_cvtepi32_pd(_mm256_cvtepu8_epi32(packed));
            *sum = _mm512_add_pd(*sum, _mm512_mul_pd(values, w));
        }
        i += 8;
    }
    std::array::from_fn(|j| {
        let mut lanes = [0.0; 8];
        _mm512_storeu_pd(lanes.as_mut_ptr(), sums[j]);
        let tail = code[j][i..]
            .iter()
            .zip(&weights[i..])
            .map(|(&c, &w)| c as f64 * w)
            .sum::<f64>();
        lanes.into_iter().sum::<f64>() + tail
    })
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
unsafe fn sq8_weighted_dot_avx512(code: &[u8], weights: &[f64]) -> f64 {
    use std::arch::x86_64::*;
    let mut sum = _mm512_setzero_pd();
    let mut i = 0;
    while i + 8 <= weights.len() {
        let packed = _mm_cvtsi64_si128(std::ptr::read_unaligned(code.as_ptr().add(i).cast()));
        let values = _mm512_cvtepi32_pd(_mm256_cvtepu8_epi32(packed));
        sum = _mm512_add_pd(
            sum,
            _mm512_mul_pd(values, _mm512_loadu_pd(weights.as_ptr().add(i))),
        );
        i += 8;
    }
    let mut lanes = [0.0; 8];
    _mm512_storeu_pd(lanes.as_mut_ptr(), sum);
    let tail = code[i..]
        .iter()
        .zip(&weights[i..])
        .map(|(&c, &w)| c as f64 * w)
        .sum::<f64>();
    lanes.into_iter().sum::<f64>() + tail
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sq8_weighted_dot_batch4_avx2(code: [&[u8]; 4], weights: &[f64]) -> [f64; 4] {
    use std::arch::x86_64::*;
    let mut sums = [[_mm256_setzero_pd(); 2]; 4];
    let mut i = 0;
    while i + 8 <= weights.len() {
        let low_weights = _mm256_loadu_pd(weights.as_ptr().add(i));
        let high_weights = _mm256_loadu_pd(weights.as_ptr().add(i + 4));
        macro_rules! row {
            ($j:literal) => {{
                let packed =
                    _mm_cvtsi64_si128(std::ptr::read_unaligned(code[$j].as_ptr().add(i).cast()));
                let codes = _mm256_cvtepu8_epi32(packed);
                let low = _mm256_cvtepi32_pd(_mm256_castsi256_si128(codes));
                let high = _mm256_cvtepi32_pd(_mm256_extracti128_si256(codes, 1));
                // Keep each row's eight accumulators and separate mul/add.
                sums[$j][0] = _mm256_add_pd(sums[$j][0], _mm256_mul_pd(low, low_weights));
                sums[$j][1] = _mm256_add_pd(sums[$j][1], _mm256_mul_pd(high, high_weights));
            }};
        }
        row!(0);
        row!(1);
        row!(2);
        row!(3);
        i += 8;
    }
    std::array::from_fn(|j| {
        let mut lanes = [0.0; 8];
        _mm256_storeu_pd(lanes.as_mut_ptr(), sums[j][0]);
        _mm256_storeu_pd(lanes.as_mut_ptr().add(4), sums[j][1]);
        let tail = code[j][i..]
            .iter()
            .zip(&weights[i..])
            .map(|(&c, &w)| c as f64 * w)
            .sum::<f64>();
        lanes.into_iter().sum::<f64>() + tail
    })
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sq8_weighted_dot_avx2(code: &[u8], weights: &[f64]) -> f64 {
    use std::arch::x86_64::*;
    let mut sums = [_mm256_setzero_pd(); 2];
    let mut i = 0;
    while i + 8 <= weights.len() {
        let packed = _mm_cvtsi64_si128(std::ptr::read_unaligned(code.as_ptr().add(i).cast()));
        let codes = _mm256_cvtepu8_epi32(packed);
        let low = _mm256_cvtepi32_pd(_mm256_castsi256_si128(codes));
        let high = _mm256_cvtepi32_pd(_mm256_extracti128_si256(codes, 1));
        // Separate multiply/add retains the portable eight-lane IEEE order.
        sums[0] = _mm256_add_pd(
            sums[0],
            _mm256_mul_pd(low, _mm256_loadu_pd(weights.as_ptr().add(i))),
        );
        sums[1] = _mm256_add_pd(
            sums[1],
            _mm256_mul_pd(high, _mm256_loadu_pd(weights.as_ptr().add(i + 4))),
        );
        i += 8;
    }
    let mut lanes = [0.0; 8];
    _mm256_storeu_pd(lanes.as_mut_ptr(), sums[0]);
    _mm256_storeu_pd(lanes.as_mut_ptr().add(4), sums[1]);
    // The portable tail is reduced separately before its final addition.
    let tail = code[i..]
        .iter()
        .zip(&weights[i..])
        .map(|(&c, &w)| c as f64 * w)
        .sum::<f64>();
    lanes.into_iter().sum::<f64>() + tail
}

fn sq4_weighted_dot(code: &[u8], weights: &[f64]) -> f64 {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: dispatched only on CPUs with AVX2; the kernel bounds loads.
        return unsafe { sq4_weighted_dot_avx2(code, weights) };
    }
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: NEON is mandatory on aarch64; the helper bounds every load.
        unsafe { sq_weighted_dot_neon_batch::<true, 1>([code], weights)[0] }
    }
    #[cfg(not(target_arch = "aarch64"))]
    sq4_weighted_dot_portable(code, weights)
}

fn sq4_weighted_dot_batch4(code: [&[u8]; 4], weights: &[f64]) -> [f64; 4] {
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: NEON is mandatory on aarch64; the helper bounds every load.
        unsafe { sq_weighted_dot_neon_batch::<true, 4>(code, weights) }
    }
    #[cfg(not(target_arch = "aarch64"))]
    code.map(|row| sq4_weighted_dot(row, weights))
}

/// Share query loads across independent records. Packed SQ4 retains the
/// portable eight-lane reduction; SQ8 retains its established FMA reduction.
#[cfg(target_arch = "aarch64")]
unsafe fn sq_weighted_dot_neon_batch<const PACKED: bool, const N: usize>(
    code: [&[u8]; N],
    weights: &[f64],
) -> [f64; N] {
    use std::arch::aarch64::*;
    let n = code.iter().fold(weights.len(), |n, row| {
        n.min(if PACKED { row.len() * 2 } else { row.len() })
    });
    let mut sums = [[vdupq_n_f64(0.); 4]; N];
    let mut i = 0;
    while i + 8 <= n {
        let w =
            std::array::from_fn::<_, 4, _>(|lane| vld1q_f64(weights.as_ptr().add(i + lane * 2)));
        for j in 0..N {
            let bytes = if PACKED {
                let packed = vcreate_u8(u64::from(std::ptr::read_unaligned(
                    code[j].as_ptr().add(i / 2).cast::<u32>(),
                )));
                vzip1_u8(vand_u8(packed, vdup_n_u8(15)), vshr_n_u8::<4>(packed))
            } else {
                vld1_u8(code[j].as_ptr().add(i))
            };
            let words = vmovl_u8(bytes);
            let low = vmovl_u16(vget_low_u16(words));
            let high = vmovl_u16(vget_high_u16(words));
            let values = [
                vcvtq_f64_u64(vmovl_u32(vget_low_u32(low))),
                vcvtq_f64_u64(vmovl_u32(vget_high_u32(low))),
                vcvtq_f64_u64(vmovl_u32(vget_low_u32(high))),
                vcvtq_f64_u64(vmovl_u32(vget_high_u32(high))),
            ];
            for lane in 0..4 {
                sums[j][lane] = if PACKED {
                    vaddq_f64(sums[j][lane], vmulq_f64(values[lane], w[lane]))
                } else {
                    vfmaq_f64(sums[j][lane], values[lane], w[lane])
                };
            }
        }
        i += 8;
    }
    std::array::from_fn(|j| {
        if PACKED {
            let mut lanes = [0.; 8];
            for lane in 0..4 {
                vst1q_f64(lanes.as_mut_ptr().add(lane * 2), sums[j][lane]);
            }
            for k in i..n {
                lanes[k % 8] += nibble(code[j], k) as f64 * weights[k];
            }
            lanes.into_iter().sum()
        } else {
            let mut value = vaddvq_f64(vaddq_f64(
                vaddq_f64(sums[j][0], sums[j][1]),
                vaddq_f64(sums[j][2], sums[j][3]),
            ));
            for k in i..n {
                value += f64::from(code[j][k]) * weights[k];
            }
            value
        }
    })
}

#[cfg(any(test, not(target_arch = "aarch64")))]
fn sq4_weighted_dot_portable(code: &[u8], weights: &[f64]) -> f64 {
    let mut sums = [0.0; 8];
    for (block, values) in weights.chunks(8).enumerate() {
        for (lane, &weight) in values.iter().enumerate() {
            sums[lane] += nibble(code, block * 8 + lane) as f64 * weight;
        }
    }
    sums.into_iter().sum()
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sq4_weighted_dot_avx2(code: &[u8], weights: &[f64]) -> f64 {
    use std::arch::x86_64::*;
    let mut sums = [_mm256_setzero_pd(); 2];
    let mask = _mm_set1_epi8(15);
    let mut i = 0;
    while i + 8 <= weights.len() {
        // Four packed bytes become eight consecutive unsigned coordinates.
        // Reads are unaligned and bounded by ceil(dimension / 2) bytes.
        let packed = _mm_cvtsi32_si128(std::ptr::read_unaligned(code.as_ptr().add(i / 2).cast()));
        let low = _mm_and_si128(packed, mask);
        let high = _mm_and_si128(_mm_srli_epi16(packed, 4), mask);
        let codes = _mm256_cvtepu8_epi32(_mm_unpacklo_epi8(low, high));
        let a = _mm256_cvtepi32_pd(_mm256_castsi256_si128(codes));
        let b = _mm256_cvtepi32_pd(_mm256_extracti128_si256(codes, 1));
        sums[0] = _mm256_add_pd(
            sums[0],
            _mm256_mul_pd(a, _mm256_loadu_pd(weights.as_ptr().add(i))),
        );
        sums[1] = _mm256_add_pd(
            sums[1],
            _mm256_mul_pd(b, _mm256_loadu_pd(weights.as_ptr().add(i + 4))),
        );
        i += 8;
    }
    let mut lanes = [0.0; 8];
    _mm256_storeu_pd(lanes.as_mut_ptr(), sums[0]);
    _mm256_storeu_pd(lanes.as_mut_ptr().add(4), sums[1]);
    let mut result = lanes.into_iter().sum::<f64>();
    while i < weights.len() {
        result += nibble(code, i) as f64 * weights[i];
        i += 1;
    }
    result
}

#[cfg(target_arch = "aarch64")]
unsafe fn sq8_weighted_dot_neon(code: &[u8], weights: &[f64]) -> f64 {
    use std::arch::aarch64::*;
    let n = code.len().min(weights.len());
    let mut sums = [vdupq_n_f64(0.0); 4];
    let mut i = 0;
    while i + 8 <= n {
        // Widen whole groups instead of scalar lane extraction/shuffling.
        // Both slices are in bounds; NEON permits these unaligned loads.
        let bytes = vmovl_u8(vld1_u8(code.as_ptr().add(i)));
        let low = vmovl_u16(vget_low_u16(bytes));
        let high = vmovl_u16(vget_high_u16(bytes));
        let values = [
            vcvtq_f64_u64(vmovl_u32(vget_low_u32(low))),
            vcvtq_f64_u64(vmovl_u32(vget_high_u32(low))),
            vcvtq_f64_u64(vmovl_u32(vget_low_u32(high))),
            vcvtq_f64_u64(vmovl_u32(vget_high_u32(high))),
        ];
        for lane in 0..4 {
            sums[lane] = vfmaq_f64(
                sums[lane],
                values[lane],
                vld1q_f64(weights.as_ptr().add(i + lane * 2)),
            );
        }
        i += 8;
    }
    let mut result = vaddvq_f64(vaddq_f64(
        vaddq_f64(sums[0], sums[1]),
        vaddq_f64(sums[2], sums[3]),
    ));
    while i < n {
        result += code[i] as f64 * weights[i];
        i += 1;
    }
    result
}

#[cfg(not(target_arch = "aarch64"))]
fn sq8_weighted_dot_portable(code: &[u8], weights: &[f64]) -> f64 {
    let mut sums = [0.0; 8];
    let mut codes = code.chunks_exact(8);
    let mut values = weights.chunks_exact(8);
    for (code, weight) in codes.by_ref().zip(values.by_ref()) {
        for lane in 0..8 {
            sums[lane] += code[lane] as f64 * weight[lane];
        }
    }
    let tail = codes
        .remainder()
        .iter()
        .zip(values.remainder())
        .map(|(&c, &w)| c as f64 * w)
        .sum::<f64>();
    sums.into_iter().sum::<f64>() + tail
}

impl Quantizer {
    /// Amortize query-table preparation over at least one SIMD group per
    /// table entry. Small probed lists keep the existing compressed scorer.
    pub(crate) fn scan_worthwhile(&self, rows: usize) -> bool {
        let bits = match self.model.config {
            QuantizationConfig::Pq { bits, .. } => bits,
            QuantizationConfig::Sq8 | QuantizationConfig::Sq4 | QuantizationConfig::Bq => 4,
            _ => return false,
        };
        rows / 16 >= 1usize << bits
    }
    pub(crate) fn prepare_scan(&self, query: &QuantQuery) -> Option<QuantScanQuery> {
        if matches!(self.model.config, QuantizationConfig::Pq { .. }) && query.lut.is_empty() {
            return None;
        }
        if self.metric() != Metric::Cosine
            || !(16..=1024).contains(&self.model.dimension)
            || !query.norm2.is_normal()
            || query.norm2 <= 0.
        {
            return None;
        }
        let dim = self.model.dimension as usize;
        if query.values.len() != dim {
            return None;
        }
        if matches!(
            self.model.config,
            QuantizationConfig::Sq8 | QuantizationConfig::Sq4
        ) {
            let charge = ControlledMemoryCharge::try_new(
                ControlledMemoryCategory::StorageScratch,
                dim * 12 + 2048,
            )
            .ok()?;
            let bits = if matches!(self.model.config, QuantizationConfig::Sq4) {
                4
            } else {
                8
            };
            let dot = super::quantized_scan::ByteDot::new(&query.sq_weights, bits)?;
            // SQ8 list navigation keeps its existing sixteen-bit query kernel
            // score. Include that kernel's error as well as this filter's.
            let navigation_error = if bits == 8 {
                query.sq_scan.as_ref()?.error()
            } else {
                0.
            };
            let error = dot.error + navigation_error;
            let norm_bound = dot
                .norm_bound(&query.sq_weights, &self.model.low, &self.model.scale)
                .map(|(offset, error)| (offset, error, navigation_error));
            return Some(QuantScanQuery {
                kernel: QuantScanKernel::Dot(dot),
                error,
                norm_bound,
                record_len: self.record_len(),
                code_len: self.code_len(),
                amplitude: None,
                center: query.center_dot,
                query_norm: query.norm2.sqrt(),
                _charge: charge,
            });
        }
        let (blocks, bits, amplitude, center) = match self.model.config {
            QuantizationConfig::Sq4 => (dim, 4, None, query.center_dot),
            QuantizationConfig::Bq => (
                dim.div_ceil(4),
                4,
                Some(9 + dim.div_ceil(8)),
                query.center_dot,
            ),
            QuantizationConfig::Pq { bits, .. } => {
                (self.model.centers.len(), bits as usize, None, 0.)
            }
            _ => return None,
        };
        let charge = ControlledMemoryCharge::try_new(
            ControlledMemoryCategory::StorageScratch,
            blocks * ((1usize << bits) + 12) + 1024,
        )
        .ok()?;
        let lut =
            super::quantized_scan::FastLut::new(blocks, bits, |b, c| match self.model.config {
                QuantizationConfig::Sq4 => query.sq_weights[b] * c as f64,
                QuantizationConfig::Bq => query.bq_lut[b * 16 + c],
                _ => query.lut[(b << bits) + c],
            })?;
        Some(QuantScanQuery {
            error: lut.error,
            norm_bound: None,
            kernel: QuantScanKernel::Lookup(lut),
            record_len: self.record_len(),
            code_len: match self.model.config {
                QuantizationConfig::Bq => dim.div_ceil(8),
                _ => self.code_len(),
            },
            amplitude,
            center,
            query_norm: query.norm2.sqrt(),
            _charge: charge,
        })
    }

    fn from_model(
        model: Model,
        mut charge: ControlledMemoryCharge,
    ) -> Result<Arc<Self>, QueryError> {
        charge.try_grow_recoverable(
            model
                .centers
                .iter()
                .enumerate()
                .map(|(part, v)| {
                    v.len() * 12
                        + v.len() / (model.offsets[part + 1] - model.offsets[part]) * 8
                        + std::mem::size_of::<PqSearch>()
                })
                .sum(),
        )?;
        let pq_centers = model
            .centers
            .iter()
            .enumerate()
            .map(|(part, centers)| {
                PqSearch::new(centers, model.offsets[part + 1] - model.offsets[part])
            })
            .collect();
        Ok(Arc::new(Self {
            model,
            pq_centers,
            _charge: charge,
        }))
    }

    pub(crate) fn code_len(&self) -> usize {
        self.model.config.code_len(self.model.dimension)
    }
    pub(crate) fn record_len(&self) -> usize {
        self.code_len() + 9
    }
    pub(crate) fn trained_rows(&self) -> usize {
        self.model.trained_rows
    }

    /// Applies only to the unchanged snapshot observed by Trainer. Scalar
    /// ranges already cover every input; cosine needs an exception only if
    /// the reconstruction can be zero. Unequal absolute BQ means likewise
    /// rule out a zero reconstruction for every possible row amplitude.
    pub(crate) fn training_rows_encodable(&self) -> bool {
        match self.model.config {
            QuantizationConfig::Sq8 | QuantizationConfig::Sq4 => {
                if self.metric() != Metric::Cosine {
                    return true;
                }
                let levels = if matches!(self.model.config, QuantizationConfig::Sq8) {
                    255.
                } else {
                    15.
                };
                self.model
                    .low
                    .iter()
                    .zip(&self.model.scale)
                    .any(|(&low, &scale)| {
                        let code = if scale == 0. {
                            0.
                        } else {
                            (-low / scale).round_ties_even().clamp(0., levels)
                        };
                        low + scale * code != 0.
                    })
            }
            QuantizationConfig::Bq if self.metric() == Metric::Cosine => {
                self.model.low.windows(2).any(|p| p[0].abs() != p[1].abs())
            }
            _ => false,
        }
    }
    pub(crate) fn name(&self) -> &'static str {
        self.model.config.name()
    }
    pub(crate) fn bytes(&self) -> usize {
        self.model.low.len() * 8
            + self.model.high.len() * 8
            + self.model.scale.len() * 8
            + self
                .model
                .centers
                .iter()
                .map(|v| v.len() * 8 + 24)
                .sum::<usize>()
            + self.model.offsets.len() * 8
            + self
                .pq_centers
                .iter()
                .map(|v| {
                    v.exact.len() * 8
                        + v.narrow.len() * 4
                        + v.norms.len() * 8
                        + std::mem::size_of::<PqSearch>()
                })
                .sum::<usize>()
    }
    fn metric(&self) -> Metric {
        match self.model.metric {
            0 => Metric::L2,
            1 => Metric::Cosine,
            2 => Metric::Dot,
            _ => unreachable!("numeric quantization metric"),
        }
    }
    pub(crate) fn serialize(
        &self,
        config: Option<&crate::storage::vector_config::VectorIndexConfig>,
    ) -> Result<Vec<u8>, QueryError> {
        let mut bytes = Vec::new();
        let mut writer =
            super::persistence::Writer::new(&mut bytes, 8).map_err(super::persistence::io_error)?;
        writer.u32(2).map_err(super::persistence::io_error)?;
        writer
            .u8(self.model.datatype as u8)
            .map_err(super::persistence::io_error)?;
        writer
            .u32(self.model.dimension)
            .map_err(super::persistence::io_error)?;
        writer
            .u8(self.model.metric)
            .map_err(super::persistence::io_error)?;
        writer
            .u64(self.model.trained_rows as u64)
            .map_err(super::persistence::io_error)?;
        writer
            .bytes(
                &serde_json::to_vec(&self.model.config)
                    .map_err(|_| super::persistence::corrupt())?,
            )
            .map_err(super::persistence::io_error)?;
        writer
            .bytes(&serde_json::to_vec(&config).map_err(|_| super::persistence::corrupt())?)
            .map_err(super::persistence::io_error)?;
        fn put_floats(
            writer: &mut super::persistence::Writer<&mut Vec<u8>>,
            values: &[f64],
        ) -> Result<(), QueryError> {
            writer
                .count(values.len())
                .map_err(super::persistence::io_error)?;
            for value in values {
                if !value.is_finite() {
                    return Err(super::persistence::corrupt());
                }
                writer
                    .u64(value.to_bits())
                    .map_err(super::persistence::io_error)?;
            }
            Ok(())
        }
        for values in [&self.model.low, &self.model.high, &self.model.scale] {
            put_floats(&mut writer, values)?;
        }
        writer
            .count(self.model.centers.len())
            .map_err(super::persistence::io_error)?;
        for center in &self.model.centers {
            put_floats(&mut writer, center)?;
        }
        writer
            .count(self.model.offsets.len())
            .map_err(super::persistence::io_error)?;
        for offset in &self.model.offsets {
            writer
                .count(*offset)
                .map_err(super::persistence::io_error)?;
        }
        writer.finish().map_err(super::persistence::io_error)?;
        Ok(bytes)
    }

    pub(crate) fn matches_definition(
        &self,
        datatype: VectorDataType,
        dimension: u32,
        metric: Metric,
        config: &QuantizationConfig,
    ) -> bool {
        self.model.datatype == datatype
            && self.model.dimension == dimension
            && self.model.metric == metric.as_u8()
            && &self.model.config == config
    }

    pub(crate) fn deserialize(bytes: &[u8]) -> Result<Arc<Self>, QueryError> {
        let mut reader = super::persistence::Reader::new(bytes, 8)?;
        if reader.u32()? != 2 {
            return Err(super::persistence::corrupt());
        }
        let datatype =
            VectorDataType::from_tag(reader.u8()?).ok_or_else(super::persistence::corrupt)?;
        let dimension = reader.u32()?;
        let metric = reader.u8()?;
        let trained_rows =
            usize::try_from(reader.u64()?).map_err(|_| super::persistence::corrupt())?;
        if datatype == VectorDataType::Binary
            || dimension == 0
            || dimension > datatype.max_dimension()
            || metric > 2
            || trained_rows == 0
        {
            return Err(super::persistence::corrupt());
        }
        let config_bytes = reader.bytes()?;
        if config_bytes.len() > 8192 {
            return Err(super::persistence::corrupt());
        }
        let config: QuantizationConfig =
            serde_json::from_slice(config_bytes).map_err(|_| super::persistence::corrupt())?;
        let definition = reader.bytes()?;
        if definition.len() > 8192 {
            return Err(super::persistence::corrupt());
        }
        let definition: Option<crate::storage::vector_config::VectorIndexConfig> =
            serde_json::from_slice(definition).map_err(|_| super::persistence::corrupt())?;
        if definition
            .as_ref()
            .is_some_and(|definition| definition.quantization != config)
        {
            return Err(super::persistence::corrupt());
        }
        let d = dimension as usize;
        let (parts, k, scalars) = match &config {
            QuantizationConfig::Sq8 | QuantizationConfig::Sq4 => (0, 0, d * 3),
            QuantizationConfig::Bq => (0, 0, d),
            QuantizationConfig::Pq {
                m,
                bits,
                train_samples,
                iterations,
            } => {
                let parts = m.unwrap_or(dimension.div_ceil(8)) as usize;
                if !matches!(bits, 4 | 8)
                    || parts == 0
                    || parts > d
                    || *iterations == 0
                    || (*train_samples as usize) < (1usize << bits)
                    || trained_rows < (1usize << bits)
                {
                    return Err(super::persistence::corrupt());
                }
                let k = 1usize << bits;
                (parts, k, d * k)
            }
            QuantizationConfig::None => return Err(super::persistence::corrupt()),
        };
        let charge = ControlledMemoryCharge::try_new_recoverable(
            ControlledMemoryCategory::DerivedCache,
            scalars
                .saturating_mul(8)
                .saturating_add(parts.saturating_mul(32))
                .saturating_add(4096),
        )?;
        fn read_floats(
            reader: &mut super::persistence::Reader<'_>,
            expected: usize,
        ) -> Result<Vec<f64>, QueryError> {
            if reader.count(8)? != expected {
                return Err(super::persistence::corrupt());
            }
            let mut out = Vec::with_capacity(expected);
            for _ in 0..expected {
                let value = f64::from_bits(reader.u64()?);
                if !value.is_finite() {
                    return Err(super::persistence::corrupt());
                }
                out.push(value);
            }
            Ok(out)
        }
        let low = read_floats(
            &mut reader,
            if matches!(
                config,
                QuantizationConfig::Sq8 | QuantizationConfig::Sq4 | QuantizationConfig::Bq
            ) {
                d
            } else {
                0
            },
        )?;
        let high = read_floats(
            &mut reader,
            if matches!(config, QuantizationConfig::Sq8 | QuantizationConfig::Sq4) {
                d
            } else {
                0
            },
        )?;
        let scale = read_floats(
            &mut reader,
            if matches!(config, QuantizationConfig::Sq8 | QuantizationConfig::Sq4) {
                d
            } else {
                0
            },
        )?;
        if low.iter().zip(&high).any(|(lo, hi)| lo > hi) || scale.iter().any(|value| *value < 0.0) {
            return Err(super::persistence::corrupt());
        }
        if reader.count(4)? != parts {
            return Err(super::persistence::corrupt());
        }
        let mut centers = Vec::with_capacity(parts);
        for part in 0..parts {
            centers.push(read_floats(
                &mut reader,
                k * (d / parts + usize::from(part < d % parts)),
            )?);
        }
        let offsets_count = reader.count(4)?;
        if offsets_count != if parts == 0 { 0 } else { parts + 1 } {
            return Err(super::persistence::corrupt());
        }
        let mut offsets = Vec::with_capacity(offsets_count);
        let mut expected = 0;
        for part in 0..offsets_count {
            let offset = reader.u32()? as usize;
            if offset != expected {
                return Err(super::persistence::corrupt());
            }
            offsets.push(offset);
            if part < parts {
                expected += d / parts + usize::from(part < d % parts);
            }
        }
        reader.finish()?;
        let model = Model {
            version: 2,
            config,
            datatype,
            dimension,
            metric,
            trained_rows,
            low,
            high,
            scale,
            centers,
            offsets,
        };
        Self::from_model(model, charge)
    }

    pub(crate) fn prepare(&self, value: &VectorValue) -> Result<QuantQuery, QueryError> {
        self.prepare_values(|| dense(value, self.metric()), false)
    }

    /// ANN navigation may use the bounded code kernel; SQL distances are
    /// still evaluated on the original heap payload by the executor.
    pub(crate) fn prepare_navigation(
        &self,
        value: &VectorValue,
        cached_norms: bool,
    ) -> Result<QuantQuery, QueryError> {
        let mut query = self.prepare_values(|| dense(value, self.metric()), true)?;
        if matches!(self.model.config, QuantizationConfig::Sq4)
            && self.metric() != Metric::L2
            && self.model.dimension <= 1024
        {
            query.sq_scan = super::scan_codes::CodeWeights::new(&query.sq_weights);
            query.scan_metric = self.metric();
        }
        if matches!(self.model.config, QuantizationConfig::Bq)
            && self.metric() != Metric::L2
            && self.model.dimension <= 1024
        {
            query
                ._charge
                .try_grow_recoverable(self.model.dimension as usize * 12)?;
            query.bq_scan = super::scan_codes::CodeWeights::new(&query.values);
            query.bq_sum = query.values.iter().sum();
        }
        query.cached_norms = cached_norms && self.metric() == Metric::Cosine;
        Ok(query)
    }

    /// A private navigation cache can retain reciprocal norms in its existing
    /// auxiliary word. Persisted records and canonical scorers keep norm².
    pub(crate) fn cache_navigation_norm(&self, bytes: &mut [u8]) {
        if self.metric() == Metric::Cosine && bytes.len() == self.record_len() && bytes[0] == 0 {
            let offset = if matches!(self.model.config, QuantizationConfig::Bq) {
                9 + (self.model.dimension as usize).div_ceil(8) + 8
            } else {
                1
            };
            let norm = f64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap());
            if norm > 0. && norm.is_finite() {
                bytes[1..9].copy_from_slice(&norm.sqrt().recip().to_le_bytes());
            }
        }
    }

    /// Only projected IVF scans use the SQ4 point bound. Keep its additional
    /// code weights out of HNSW probes and ordinary compressed full scans.
    pub(crate) fn prepare_ivf(
        &self,
        value: &VectorValue,
        projected: bool,
    ) -> Result<QuantQuery, QueryError> {
        let mut query = self.prepare(value)?;
        if projected
            && matches!(self.model.config, QuantizationConfig::Sq4)
            && self.metric() == Metric::Cosine
            && (16..=1024).contains(&self.model.dimension)
            && norm2(&self.model.scale).sqrt() * 0.5 < 1.
        {
            query.sq_scan = super::scan_codes::CodeWeights::new(&query.sq_weights);
            query.scan_metric = self.metric();
        }
        Ok(query)
    }
    fn prepare_values(
        &self,
        make_values: impl FnOnce() -> Vec<f64>,
        navigation: bool,
    ) -> Result<QuantQuery, QueryError> {
        let extra = match self.model.config {
            QuantizationConfig::Pq { bits, .. } => self.model.centers.len() * (1usize << bits) * 8,
            QuantizationConfig::Bq => (self.model.dimension as usize).div_ceil(4) * 16 * 8,
            QuantizationConfig::Sq8 | QuantizationConfig::Sq4 => self.model.dimension as usize * 12,
            _ => 0,
        };
        let charge = ControlledMemoryCharge::try_new_recoverable(
            ControlledMemoryCategory::StorageScratch,
            self.model.dimension as usize * 8 + extra,
        )?;
        let values = make_values();
        let squared_norm = norm2(&values);
        let mut q = QuantQuery {
            values,
            norm2: squared_norm,
            lut: Vec::new(),
            bq_lut: Vec::new(),
            center_dot: 0.0,
            sq_weights: Vec::new(),
            sq_scan: None,
            scan_record_len: self.record_len(),
            scan_metric: Metric::L2,
            ann_navigation: navigation,
            bq_scan: None,
            bq_sum: 0.,
            pq_scan: Vec::new(),
            pq_error: 0.,
            pq_scale: 1.,
            cached_norms: false,
            inverse_norm: if squared_norm > 0. {
                squared_norm.sqrt().recip()
            } else {
                0.
            },
            _charge: charge,
        };
        if matches!(
            self.model.config,
            QuantizationConfig::Sq8 | QuantizationConfig::Sq4
        ) && self.metric() != Metric::L2
        {
            q.sq_weights = q
                .values
                .iter()
                .zip(&self.model.scale)
                .map(|(x, scale)| x * scale)
                .collect();
            q.center_dot = q
                .values
                .iter()
                .zip(&self.model.low)
                .map(|(x, lo)| x * lo)
                .sum();
            if matches!(self.model.config, QuantizationConfig::Sq8) {
                // Graph probes visit short, scattered groups. Dense scans
                // reuse the split-byte weights over complete posting lists.
                q.sq_scan = if navigation {
                    super::scan_codes::CodeWeights::new(&q.sq_weights)
                } else {
                    super::scan_codes::CodeWeights::for_byte_rows(
                        &q.sq_weights,
                        super::scan_codes::CodeKernel::detected(),
                    )
                };
                q.scan_metric = self.metric();
            }
        }
        if let QuantizationConfig::Pq { bits, .. } = self.model.config {
            let mut magnitude = 0.;
            let mut subnormal = 0.;
            let mut max_width = 0;
            let mut max_part: f64 = 0.;
            let float_max_squared = f64::from(f32::MAX).powi(2);
            let candidate = navigation
                && self.metric() != Metric::L2
                && q.norm2 <= float_max_squared
                && self
                    .pq_centers
                    .iter()
                    .all(|c| !c.narrow.is_empty() && c.max_norm <= float_max_squared);
            if candidate {
                for (part, centers) in self.pq_centers.iter().enumerate() {
                    let values = &q.values[self.model.offsets[part]..self.model.offsets[part + 1]];
                    let query_norm = norm2(values).sqrt();
                    let center_norm = centers.max_norm.sqrt();
                    let bound = query_norm * center_norm * (1. + 1e-10);
                    magnitude += bound;
                    max_part = max_part.max(bound);
                    subnormal += f64::from(f32::MIN_POSITIVE)
                        * (values.len() as f64).sqrt()
                        * (query_norm + center_norm + values.len() as f64 + 1.)
                        * 4.;
                    max_width = max_width.max(values.len());
                }
            }
            let parts = self.pq_centers.len();
            q.pq_scale = max_part / 32767.;
            q.pq_error = (4 * max_width + 2 * parts.div_ceil(4) + 16) as f64
                * f64::from(f32::EPSILON)
                * magnitude
                + subnormal
                + (0.5 + 1e-10) * q.pq_scale * parts as f64;
            if candidate
                && magnitude > 0.
                && magnitude < f64::from(f32::MAX) / 4.
                && q.pq_error.is_finite()
                && q.pq_scale.is_normal()
                && q.pq_error < magnitude * 1e-3
            {
                q.pq_scan = Vec::with_capacity(parts * (1usize << bits));
                for part in 0..parts {
                    let values = &q.values[self.model.offsets[part]..self.model.offsets[part + 1]];
                    self.pq_centers[part].append_navigation_lut(values, q.pq_scale, &mut q.pq_scan);
                }
                let prepaid = parts * (1usize << bits) * 8;
                let actual = q.pq_scan.capacity() * std::mem::size_of::<i16>();
                if actual <= prepaid {
                    q._charge.shrink(prepaid - actual);
                } else {
                    q._charge.try_grow_recoverable(actual - prepaid)?;
                }
            } else {
                q.lut = Vec::with_capacity(parts * (1usize << bits));
                for part in 0..parts {
                    let values = &q.values[self.model.offsets[part]..self.model.offsets[part + 1]];
                    self.pq_centers[part].append_lut(values, self.metric(), &mut q.lut);
                }
            }
        }
        if matches!(self.model.config, QuantizationConfig::Bq) {
            q.bq_lut = Vec::with_capacity((self.model.dimension as usize).div_ceil(4) * 16);
            q.center_dot = q
                .values
                .iter()
                .zip(&self.model.low)
                .map(|(x, y)| x * y)
                .sum();
            for chunk in q.values.chunks(4) {
                for mask in 0..16 {
                    q.bq_lut.push(
                        chunk
                            .iter()
                            .enumerate()
                            .map(|(i, x)| if mask & (1 << i) != 0 { *x } else { -*x })
                            .sum(),
                    );
                }
            }
        }
        Ok(q)
    }
    /// Build graph probes directly from reconstructed f64 components. Narrowing
    /// a compressed node to FLOAT32 can erase subnormal BQ amplitudes.
    pub(crate) fn prepare_payload(
        &self,
        bytes: &[u8],
        file: Option<&Arc<VectorIndexFile>>,
    ) -> Result<QuantQuery, QueryError> {
        if bytes.first() == Some(&1) {
            return self.prepare(&self.exception(bytes, file)?);
        }
        if bytes.len() != self.record_len() || bytes[0] != 0 {
            return Err(crate::storage::error(
                crate::error::catalog::ER_GET_ERRNO,
                "corrupt compressed vector record",
            ));
        }
        self.prepare_values(
            || {
                let mut values: Vec<_> = (0..self.model.dimension as usize)
                    .map(|i| self.component(&bytes[9..], i))
                    .collect();
                if self.metric() == Metric::Cosine {
                    let norm = norm2(&values).sqrt();
                    if norm > 0.0 {
                        for v in &mut values {
                            *v /= norm;
                        }
                    }
                }
                values
            },
            false,
        )
    }
    pub(crate) fn encode(&self, value: &VectorValue) -> Option<Vec<u8>> {
        let v = dense(value, self.metric());
        let mut code = vec![0; self.code_len()];
        match self.model.config {
            QuantizationConfig::Sq8 | QuantizationConfig::Sq4 => {
                let levels = if matches!(self.model.config, QuantizationConfig::Sq8) {
                    255.0
                } else {
                    15.0
                };
                for (i, &x) in v.iter().enumerate() {
                    let lo = self.model.low[i];
                    let scale = self.model.scale[i];
                    if x < lo || x > self.model.high[i] {
                        return None;
                    }
                    let c = if scale == 0.0 {
                        if x != lo {
                            return None;
                        }
                        0
                    } else {
                        ((x - lo) / scale).round_ties_even().clamp(0.0, levels) as usize
                    };
                    if levels == 255.0 {
                        code[i] = c as u8;
                    } else {
                        put_nibble(&mut code, i, c);
                    }
                }
            }
            QuantizationConfig::Pq { bits, .. } => {
                for part in 0..self.model.centers.len() {
                    let start = self.model.offsets[part];
                    let end = self.model.offsets[part + 1];
                    let best = self.pq_centers[part].nearest(&v[start..end]);
                    if bits == 8 {
                        code[part] = best.1 as u8;
                    } else {
                        put_nibble(&mut code, part, best.1);
                    }
                }
            }
            QuantizationConfig::Bq => {
                let offset = (self.model.dimension as usize).div_ceil(8);
                let a = v
                    .iter()
                    .zip(&self.model.low)
                    .map(|(x, c)| (x - c).abs())
                    .sum::<f64>()
                    / v.len() as f64;
                let mut recon_norm = 0.0;
                for (i, (&x, &c)) in v.iter().zip(&self.model.low).enumerate() {
                    let s = if x >= c {
                        code[i / 8] |= 1 << (i % 8);
                        1.0
                    } else {
                        -1.0
                    };
                    let y = c + a * s;
                    if y.abs() > f32::MAX as f64 {
                        return None;
                    }
                    recon_norm += y * y;
                }
                code[offset..offset + 8].copy_from_slice(&a.to_le_bytes());
                code[offset + 8..offset + 16].copy_from_slice(&recon_norm.to_le_bytes());
            }
            QuantizationConfig::None => return None,
        }
        if self.metric() == Metric::Cosine && (0..v.len()).all(|i| self.component(&code, i) == 0.0)
        {
            return None;
        }
        Some(code)
    }
    fn component(&self, code: &[u8], i: usize) -> f64 {
        match self.model.config {
            QuantizationConfig::Sq8 => self.model.low[i] + self.model.scale[i] * code[i] as f64,
            QuantizationConfig::Sq4 => {
                self.model.low[i] + self.model.scale[i] * nibble(code, i) as f64
            }
            QuantizationConfig::Pq { bits, .. } => {
                let part = self.model.offsets.partition_point(|&offset| offset <= i) - 1;
                let width = self.model.offsets[part + 1] - self.model.offsets[part];
                let c = if bits == 8 {
                    code[part] as usize
                } else {
                    nibble(code, part)
                };
                self.model.centers[part][c * width + i - self.model.offsets[part]]
            }
            QuantizationConfig::Bq => {
                let offset = (self.model.dimension as usize).div_ceil(8);
                let a = f64::from_le_bytes(code[offset..offset + 8].try_into().unwrap());
                self.model.low[i]
                    + a * if code[i / 8] & (1 << (i % 8)) != 0 {
                        1.0
                    } else {
                        -1.0
                    }
            }
            QuantizationConfig::None => unreachable!(),
        }
    }
    pub(crate) fn score(&self, code: &[u8], query: &QuantQuery) -> f64 {
        let metric = self.metric();
        let mut score = 0.0;
        let mut norm = 0.0;
        match self.model.config {
            QuantizationConfig::Sq4 => {
                // Decode packed pairs directly. Calling component() for every
                // coordinate repeats the model dispatch and bounds checks in
                // the innermost navigation loop. Independent lanes expose the
                // same full-width affine arithmetic to SIMD, including tails.
                let mut scores = [0.0; 8];
                let mut norms = [0.0; 8];
                for (block, values) in query.values.chunks(8).enumerate() {
                    for (lane, &x) in values.iter().enumerate() {
                        let i = block * 8 + lane;
                        let c = ((code[i / 2] >> ((i % 2) * 4)) & 15) as f64;
                        let y = self.model.low[i] + self.model.scale[i] * c;
                        scores[lane] += if metric == Metric::L2 {
                            (x - y) * (x - y)
                        } else {
                            x * y
                        };
                        if metric == Metric::Cosine {
                            norms[lane] += y * y;
                        }
                    }
                }
                score = scores.into_iter().sum();
                norm = norms.into_iter().sum();
            }
            QuantizationConfig::Sq8 => {
                // Keep per-dimension affine scales and full f64 range. Explicit
                // independent lanes expose SIMD without a scalar component()
                // call or a metric/config dispatch for every coordinate.
                let mut scores = [0.0; 8];
                let mut norms = [0.0; 8];
                for (block, chunk) in code.chunks(8).enumerate() {
                    for (lane, &c) in chunk.iter().enumerate() {
                        let i = block * 8 + lane;
                        let y = self.model.low[i] + self.model.scale[i] * c as f64;
                        let x = query.values[i];
                        scores[lane] += if metric == Metric::L2 {
                            (x - y) * (x - y)
                        } else {
                            x * y
                        };
                        norms[lane] += y * y;
                    }
                }
                score = scores.into_iter().sum();
                norm = norms.into_iter().sum();
            }
            QuantizationConfig::Pq { bits, .. } => {
                let k = 1usize << bits;
                let mut scores = [0.; 4];
                let mut norms = [0.; 4];
                for part in 0..self.model.centers.len() {
                    let c = if bits == 8 {
                        code[part] as usize
                    } else {
                        nibble(code, part)
                    };
                    let entry = if query.lut.is_empty() {
                        let start = self.model.offsets[part];
                        let end = self.model.offsets[part + 1];
                        query.values[start..end]
                            .iter()
                            .zip(
                                &self.model.centers[part]
                                    [c * (end - start)..(c + 1) * (end - start)],
                            )
                            .map(|(x, y)| x * y)
                            .sum()
                    } else {
                        query.lut[part * k + c]
                    };
                    scores[part & 3] += entry;
                    if metric == Metric::Cosine {
                        norms[part & 3] += self.pq_centers[part].norms[c];
                    }
                }
                score = scores.into_iter().sum();
                norm = norms.into_iter().sum();
            }
            QuantizationConfig::Bq => {
                let d = self.model.dimension as usize;
                let offset = d.div_ceil(8);
                let a = f64::from_le_bytes(code[offset..offset + 8].try_into().unwrap());
                norm = f64::from_le_bytes(code[offset + 8..offset + 16].try_into().unwrap());
                // Independent lookup accumulators avoid a serial dependency
                // through every nibble of a wide binary reconstruction.
                let mut sums = [0.; 4];
                for block in 0..d.div_ceil(4) {
                    sums[block & 3] += query.bq_lut[block * 16 + nibble(code, block)];
                }
                let weighted = sums.into_iter().sum::<f64>();
                score = query.center_dot + a * weighted;
                if metric == Metric::L2 {
                    let value = (query.norm2 + norm - 2.0 * score).max(0.0);
                    if value > 1e-12 * (query.norm2 + norm) {
                        return value;
                    }
                    return query
                        .values
                        .iter()
                        .enumerate()
                        .map(|(i, x)| (x - self.component(code, i)).powi(2))
                        .sum();
                }
            }
            _ => {
                for (i, &x) in query.values.iter().enumerate() {
                    let y = self.component(code, i);
                    if metric == Metric::L2 {
                        score += (x - y) * (x - y);
                    } else {
                        score += x * y;
                        norm += y * y;
                    }
                }
            }
        }
        match metric {
            Metric::L2 => score,
            Metric::Dot => -score,
            Metric::Cosine => {
                if norm > 0.0 && query.norm2 > 0.0 {
                    1.0 - (score / (query.norm2 * norm).sqrt()).clamp(-1.0, 1.0)
                } else {
                    f64::INFINITY
                }
            }
            _ => unreachable!(),
        }
    }
    pub(crate) fn store(
        &self,
        value: &VectorValue,
        file: Option<&Arc<VectorIndexFile>>,
    ) -> Result<VectorValue, QueryError> {
        let _scratch = ControlledMemoryCharge::try_new_recoverable(
            ControlledMemoryCategory::StorageScratch,
            self.model.dimension as usize * 8 + self.record_len() * 2 + value.len() + 12,
        )?;
        self.store_with_reserved_scratch(value, file)
    }

    /// The caller must hold admission for dense values, payloads and encoding
    /// workspace for the whole call. Bulk writers reuse that bounded workspace.
    pub(crate) fn store_with_reserved_scratch(
        &self,
        value: &VectorValue,
        file: Option<&Arc<VectorIndexFile>>,
    ) -> Result<VectorValue, QueryError> {
        let mut bytes = vec![0; self.record_len()];
        if let Some(code) = self.encode(value) {
            // The header's auxiliary word stores the reconstructed cosine norm.
            // Exception records use the same word for their blob pointer.
            if self.metric() == Metric::Cosine {
                let norm = match self.model.config {
                    QuantizationConfig::Pq { bits, .. } => self
                        .pq_centers
                        .iter()
                        .enumerate()
                        .map(|(part, centers)| {
                            let c = if bits == 8 {
                                code[part] as usize
                            } else {
                                nibble(&code, part)
                            };
                            centers.norms[c]
                        })
                        .sum(),
                    QuantizationConfig::Bq => {
                        let p = self.model.dimension.div_ceil(8) as usize + 8;
                        f64::from_le_bytes(code[p..p + 8].try_into().unwrap())
                    }
                    _ => self
                        .model
                        .low
                        .iter()
                        .zip(&self.model.scale)
                        .enumerate()
                        .map(|(i, (&lo, &scale))| {
                            let c = if matches!(self.model.config, QuantizationConfig::Sq4) {
                                nibble(&code, i) as f64
                            } else {
                                code[i] as f64
                            };
                            (lo + scale * c).powi(2)
                        })
                        .sum::<f64>(),
                };
                bytes[1..9].copy_from_slice(&norm.to_le_bytes());
            }
            bytes[9..].copy_from_slice(&code);
        } else {
            bytes[0] = 1;
            if let Some(file) = file {
                let raw = value.encode();
                let head = file.append_quantization_blob(&raw)?;
                bytes[1..9].copy_from_slice(&head.to_le_bytes());
            } else {
                bytes.truncate(9);
                bytes.extend(value.encode());
            }
        }
        Ok(VectorValue::new(
            VectorDataType::Int8,
            bytes.len() as u32,
            bytes,
        ))
    }
    fn exception(
        &self,
        bytes: &[u8],
        file: Option<&Arc<VectorIndexFile>>,
    ) -> Result<VectorValue, QueryError> {
        if bytes.len() < 9 {
            return Err(super::persistence::corrupt());
        }
        let _scratch = ControlledMemoryCharge::try_new_recoverable(
            ControlledMemoryCategory::StorageScratch,
            (self.model.datatype.payload_len(self.model.dimension) + 12) * 3,
        )?;
        let raw = if let Some(file) = file {
            file.read_quantization_blob(
                u64::from_le_bytes(bytes[1..9].try_into().unwrap()),
                self.model.datatype.payload_len(self.model.dimension) + 12,
            )?
        } else {
            bytes[9..].to_vec()
        };
        let value = VectorValue::decode(&raw).ok_or_else(super::persistence::corrupt)?;
        codec::validate_internal(&value).map_err(|_| super::persistence::corrupt())?;
        if value.datatype != self.model.datatype || value.dimension != self.model.dimension {
            return Err(super::persistence::corrupt());
        }
        Ok(value)
    }
    pub(crate) fn score_payload(
        &self,
        bytes: &[u8],
        file: Option<&Arc<VectorIndexFile>>,
        query: &VectorValue,
        prepared: Option<&QuantQuery>,
    ) -> Result<f64, QueryError> {
        if bytes.first() == Some(&1) {
            let value = self.exception(bytes, file)?;
            if let Some(prepared) = prepared {
                let norm = if self.metric() == Metric::Cosine {
                    (0..value.dimension as usize)
                        .map(|i| value.element(i).powi(2))
                        .sum::<f64>()
                        .sqrt()
                } else {
                    1.0
                };
                if norm == 0.0 {
                    return Ok(f64::INFINITY);
                }
                let mut result = 0.0;
                for (i, &x) in prepared.values.iter().enumerate() {
                    let y = value.element(i) / norm;
                    result += if self.metric() == Metric::L2 {
                        (x - y).powi(2)
                    } else {
                        x * y
                    };
                }
                return Ok(match self.metric() {
                    Metric::L2 => result,
                    Metric::Dot => -result,
                    Metric::Cosine => 1.0 - (result / prepared.norm2.sqrt()).clamp(-1.0, 1.0),
                    _ => unreachable!(),
                });
            }
            return super::distance::typed_ordering_distance(query, &value, self.metric());
        }
        if bytes.len() != self.record_len() || bytes[0] != 0 {
            return Err(crate::storage::error(
                crate::error::catalog::ER_GET_ERRNO,
                "corrupt compressed vector record",
            ));
        }
        let score = |prepared: &QuantQuery| {
            if !prepared.sq_weights.is_empty() {
                let norm = f64::from_le_bytes(bytes[1..9].try_into().unwrap());
                // Older records have a zero auxiliary word. Keep their exact
                // decoder as the fallback, including zero-norm validation.
                if self.metric() == Metric::Dot || (norm > 0.0 && norm.is_finite()) {
                    let weighted = if matches!(self.model.config, QuantizationConfig::Sq4) {
                        sq4_weighted_dot(&bytes[9..], &prepared.sq_weights)
                    } else {
                        sq8_weighted_dot(&bytes[9..], &prepared.sq_weights)
                    };
                    let dot = prepared.center_dot + weighted;
                    if dot.abs() <= (prepared.center_dot.abs() + weighted.abs()) * 1e-12 {
                        return self.score(&bytes[9..], prepared);
                    }
                    return match self.metric() {
                        Metric::Dot => -dot,
                        Metric::Cosine if prepared.norm2 > 0.0 => {
                            1.0 - (dot / (prepared.norm2 * norm).sqrt()).clamp(-1.0, 1.0)
                        }
                        _ => f64::INFINITY,
                    };
                }
            }
            self.score(&bytes[9..], prepared)
        };
        if let Some(prepared) = prepared {
            Ok(score(prepared))
        } else {
            Ok(score(&self.prepare(query)?))
        }
    }

    #[inline]
    pub(crate) fn navigation_score_payload(
        &self,
        bytes: &[u8],
        file: Option<&Arc<VectorIndexFile>>,
        query: &VectorValue,
        prepared: Option<&QuantQuery>,
    ) -> Result<f64, QueryError> {
        if let Some(score) = prepared
            .filter(|q| q.ann_navigation)
            .and_then(|q| self.scan_score(bytes, q))
        {
            return Ok(score);
        }
        if let Some(prepared) = prepared.filter(|q| q.ann_navigation && q.bq_scan.is_some()) {
            if let Some(scores) = self.bq_navigation_scores([bytes], prepared) {
                return Ok(scores[0]);
            }
        }
        if let Some(prepared) = prepared.filter(|q| q.ann_navigation) {
            if let Some(scores) = self.pq_navigation_scores([bytes], prepared) {
                return Ok(scores[0]);
            }
        }
        if let Some(prepared) = prepared.filter(|q| q.cached_norms) {
            if self.metric() == Metric::Cosine && bytes.len() == self.record_len() && bytes[0] == 0
            {
                return Ok(self.score(&bytes[9..], prepared));
            }
        }
        self.score_payload(bytes, file, query, prepared)
    }

    #[inline]
    pub(crate) fn navigation_scores4(
        &self,
        rows: [&[u8]; 4],
        file: Option<&Arc<VectorIndexFile>>,
        query: &VectorValue,
        prepared: Option<&QuantQuery>,
    ) -> Result<[f64; 4], QueryError> {
        if let Some(prepared) = prepared.filter(|q| q.ann_navigation && q.bq_scan.is_some()) {
            if let Some(scores) = self.bq_navigation_scores(rows, prepared) {
                return Ok(scores);
            }
        }
        if let Some(prepared) = prepared.filter(|q| q.ann_navigation) {
            if let Some(scores) = self.pq_navigation_scores(rows, prepared) {
                return Ok(scores);
            }
        }
        if prepared.is_some_and(|q| q.ann_navigation) {
            if prepared.is_some_and(|q| {
                q.has_scan()
                    || (matches!(self.model.config, QuantizationConfig::Sq4) && q.sq_scan.is_some())
            }) {
                return self.scan_payloads4(rows, file, query, prepared);
            }
            Ok([
                self.navigation_score_payload(rows[0], file, query, prepared)?,
                self.navigation_score_payload(rows[1], file, query, prepared)?,
                self.navigation_score_payload(rows[2], file, query, prepared)?,
                self.navigation_score_payload(rows[3], file, query, prepared)?,
            ])
        } else {
            self.score_payloads4(rows, file, query, prepared)
        }
    }

    fn bq_navigation_scores<const N: usize>(
        &self,
        rows: [&[u8]; N],
        query: &QuantQuery,
    ) -> Option<[f64; N]> {
        let weights = query.bq_scan.as_ref()?;
        let dimension = self.model.dimension as usize;
        if dimension > 1024
            || rows
                .iter()
                .any(|row| row.len() != self.record_len() || row[0] != 0)
        {
            return None;
        }
        let weighted = weights.dot_bits(
            rows.map(|row| &row[9..9 + dimension.div_ceil(8)]),
            dimension,
        )?;
        Some(std::array::from_fn(|j| {
            let offset = 9 + dimension.div_ceil(8);
            let amplitude = f64::from_le_bytes(rows[j][offset..offset + 8].try_into().unwrap());
            let norm = if query.cached_norms {
                f64::from_le_bytes(rows[j][1..9].try_into().unwrap())
            } else {
                f64::from_le_bytes(rows[j][offset + 8..offset + 16].try_into().unwrap())
            };
            let signs = 2. * weighted[j] / 255. - query.bq_sum;
            let dot = query.center_dot + amplitude * signs;
            let error = amplitude.abs() * 2. / 255. * weights.error()
                + 1e-12 * (query.center_dot.abs() + (amplitude * signs).abs());
            if !dot.is_finite()
                || dot.abs() <= 64. * error
                || (query.cached_norms && !(norm > 0. && norm.is_finite()))
            {
                return self.score(&rows[j][9..], query);
            }
            match self.metric() {
                Metric::Dot => -dot,
                Metric::Cosine if norm > 0. && query.norm2 > 0. => {
                    query.navigation_cosine(dot, norm)
                }
                _ => f64::INFINITY,
            }
        }))
    }

    /// Model norms are query-independent and already stored in current PQ
    /// records. Avoid a second random lookup and sum for every code part.
    fn pq_navigation_scores<const N: usize>(
        &self,
        rows: [&[u8]; N],
        query: &QuantQuery,
    ) -> Option<[f64; N]> {
        let QuantizationConfig::Pq { bits, .. } = self.model.config else {
            return None;
        };
        let metric = self.metric();
        let parts = self.model.centers.len();
        if !matches!(bits, 4 | 8) || parts == 0 || parts > 65536 {
            return None;
        }
        let entries = parts.checked_mul(1usize << bits)?;
        let bytes = 9 + if bits == 8 { parts } else { parts.div_ceil(2) };
        if metric == Metric::L2 || rows.iter().any(|row| row.len() != bytes || row[0] != 0) {
            return None;
        }
        let dots = if !query.pq_scan.is_empty() {
            if query.pq_scan.len() != entries {
                return None;
            }
            let mut sums = [[0i32; 4]; N];
            for part in 0..parts {
                for j in 0..N {
                    // SAFETY: row/code widths and the complete table shape
                    // were checked above. Each byte/nibble is below 2^bits;
                    // part < parts bounds every lookup. The i32 total fits
                    // even for 65,536 parts of magnitude at most 32,767.
                    let c = if bits == 8 {
                        unsafe { *rows[j].as_ptr().add(9 + part) as usize }
                    } else {
                        unsafe {
                            ((*rows[j].as_ptr().add(9 + part / 2) >> ((part % 2) * 4)) & 15)
                                as usize
                        }
                    };
                    sums[j][part & 3] +=
                        i32::from(unsafe { *query.pq_scan.as_ptr().add((part << bits) + c) });
                }
            }
            sums.map(|s| f64::from(s.into_iter().sum::<i32>()) * query.pq_scale)
        } else {
            if query.lut.len() != entries {
                return None;
            }
            let mut sums = [[0.; 4]; N];
            for part in 0..parts {
                for j in 0..N {
                    // SAFETY: the same complete row/table validation as above.
                    let c = if bits == 8 {
                        unsafe { *rows[j].as_ptr().add(9 + part) as usize }
                    } else {
                        unsafe {
                            ((*rows[j].as_ptr().add(9 + part / 2) >> ((part % 2) * 4)) & 15)
                                as usize
                        }
                    };
                    sums[j][part & 3] += unsafe { *query.lut.as_ptr().add((part << bits) + c) };
                }
            }
            sums.map(|s| s.into_iter().sum::<f64>())
        };
        Some(std::array::from_fn(|j| {
            let dot = dots[j];
            if !query.pq_scan.is_empty() && dot.abs() <= 64. * query.pq_error {
                return self.score(&rows[j][9..], query);
            }
            if metric == Metric::Dot {
                return -dot;
            }
            let norm = f64::from_le_bytes(rows[j][1..9].try_into().unwrap());
            if !(norm > 0. && norm.is_finite()) {
                return self.score(&rows[j][9..], query);
            }
            if query.norm2 > 0. {
                query.navigation_cosine(dot, norm)
            } else {
                f64::INFINITY
            }
        }))
    }

    /// Score independent SQ probes with shared query loads, preserving the
    /// single-row reductions and its cancellation/legacy/exception fallbacks.
    pub(crate) fn score_payloads4(
        &self,
        rows: [&[u8]; 4],
        file: Option<&Arc<VectorIndexFile>>,
        query: &VectorValue,
        prepared: Option<&QuantQuery>,
    ) -> Result<[f64; 4], QueryError> {
        let scalar = || {
            Ok([
                self.score_payload(rows[0], file, query, prepared)?,
                self.score_payload(rows[1], file, query, prepared)?,
                self.score_payload(rows[2], file, query, prepared)?,
                self.score_payload(rows[3], file, query, prepared)?,
            ])
        };
        let Some(prepared) = prepared.filter(|q| !q.sq_weights.is_empty()) else {
            return scalar();
        };
        if !matches!(
            self.model.config,
            QuantizationConfig::Sq8 | QuantizationConfig::Sq4
        ) || rows
            .iter()
            .any(|row| row.len() != self.record_len() || row[0] != 0)
        {
            return scalar();
        }
        let norms = rows.map(|row| f64::from_le_bytes(row[1..9].try_into().unwrap()));
        if self.metric() != Metric::Dot && norms.iter().any(|n| *n <= 0.0 || !n.is_finite()) {
            return scalar();
        }
        let codes = rows.map(|row| &row[9..]);
        let weighted = if matches!(self.model.config, QuantizationConfig::Sq4) {
            sq4_weighted_dot_batch4(codes, &prepared.sq_weights)
        } else {
            sq8_weighted_dot_batch4(codes, &prepared.sq_weights)
        };
        Ok(std::array::from_fn(|j| {
            let dot = prepared.center_dot + weighted[j];
            if dot.abs() <= (prepared.center_dot.abs() + weighted[j].abs()) * 1e-12 {
                return self.score(&rows[j][9..], prepared);
            }
            match self.metric() {
                Metric::Dot => -dot,
                Metric::Cosine if prepared.norm2 > 0.0 => {
                    1.0 - (dot / (prepared.norm2 * norms[j]).sqrt()).clamp(-1.0, 1.0)
                }
                _ => f64::INFINITY,
            }
        }))
    }
    /// List-scan scores of four records: `score_payloads4`'s affine SQ8
    /// estimate reduced by the code kernel (see `scan_score`). Records that
    /// need the wide scorer keep it.
    pub(crate) fn scan_payloads4(
        &self,
        rows: [&[u8]; 4],
        file: Option<&Arc<VectorIndexFile>>,
        query: &VectorValue,
        prepared: Option<&QuantQuery>,
    ) -> Result<[f64; 4], QueryError> {
        let Some(fast) = prepared.filter(|q| {
            q.has_scan()
                || (q.ann_navigation
                    && matches!(self.model.config, QuantizationConfig::Sq4)
                    && q.sq_scan.is_some())
        }) else {
            return self.score_payloads4(rows, file, query, prepared);
        };
        if matches!(
            self.model.config,
            QuantizationConfig::Sq8 | QuantizationConfig::Sq4
        ) && rows
            .iter()
            .all(|row| row.len() == fast.scan_record_len && row[0] == 0)
        {
            let norms = rows.map(|row| f64::from_le_bytes(row[1..9].try_into().unwrap()));
            if fast.scan_metric == Metric::Dot || norms.iter().all(|n| *n > 0. && n.is_finite()) {
                // Share weight loads across four independent records. The code
                // kernel preserves each single-row integer reduction exactly.
                let scan = fast.sq_scan.as_ref().unwrap();
                let codes = rows.map(|row| &row[9..]);
                let weighted = if matches!(self.model.config, QuantizationConfig::Sq4) {
                    scan.dot_packed(codes, fast.values.len()).unwrap()
                } else {
                    scan.dot_batch(codes)
                };
                return Ok(std::array::from_fn(|j| {
                    let dot = fast.center_dot + weighted[j];
                    if dot.abs()
                        <= 64. * scan.error() + (fast.center_dot.abs() + weighted[j].abs()) * 1e-12
                    {
                        return self.score(&rows[j][9..], fast);
                    }
                    match fast.scan_metric {
                        Metric::Dot => -dot,
                        Metric::Cosine if fast.norm2 > 0. => fast.navigation_cosine(dot, norms[j]),
                        _ => f64::INFINITY,
                    }
                }));
            }
        }
        let mut scores = [0.0; 4];
        for (score, row) in scores.iter_mut().zip(rows) {
            *score = match self.scan_score(row, fast) {
                Some(score) => score,
                None => self.score_payload(row, file, query, prepared)?,
            };
        }
        Ok(scores)
    }

    /// One scalar record's list-scan score: `score_payload`'s affine estimate
    /// with the weighted code sum from the code kernel. A row whose estimate
    /// lies within the kernel's error of cancellation keeps the wide decoder.
    /// `None` when the record needs the wide scorer (no scan weights, an
    /// exception, legacy or malformed record).
    #[inline]
    pub(crate) fn scan_score(&self, bytes: &[u8], prepared: &QuantQuery) -> Option<f64> {
        let scan = prepared.sq_scan.as_ref()?;
        let packed = matches!(self.model.config, QuantizationConfig::Sq4);
        let dimension = prepared.sq_weights.len();
        if bytes.len() != prepared.scan_record_len
            || bytes.len()
                != 9 + if packed {
                    dimension.div_ceil(2)
                } else {
                    dimension
                }
            || bytes[0] != 0
        {
            return None;
        }
        let norm = f64::from_le_bytes(bytes[1..9].try_into().ok()?);
        let metric = prepared.scan_metric;
        if metric != Metric::Dot && !(norm > 0.0 && norm.is_finite()) {
            return None;
        }
        let weighted = if packed {
            scan.dot_packed([&bytes[9..]], dimension)?[0]
        } else {
            scan.dot(&bytes[9..])
        };
        let dot = prepared.center_dot + weighted;
        if dot.abs() <= 64.0 * scan.error() + (prepared.center_dot.abs() + weighted.abs()) * 1e-12 {
            return Some(self.score(&bytes[9..], prepared));
        }
        Some(match metric {
            Metric::Dot => -dot,
            Metric::Cosine if prepared.norm2 > 0.0 => prepared.navigation_cosine(dot, norm),
            _ => f64::INFINITY,
        })
    }

    pub(crate) fn scan_lower_bound(&self, bytes: &[u8], query: &QuantQuery) -> Option<f64> {
        if !matches!(self.model.config, QuantizationConfig::Sq4) || self.metric() != Metric::Cosine
        {
            return None;
        }
        let score = self.scan_score(bytes, query)?;
        let norm = f64::from_le_bytes(bytes[1..9].try_into().ok()?);
        let divisor = (norm * query.norm2).sqrt();
        if !divisor.is_normal() || divisor <= 0. {
            return None;
        }
        Some(
            score
                - (query.sq_scan.as_ref()?.error() / 17. + 1e-10 * (1. + query.center_dot.abs()))
                    / divisor,
        )
    }

    /// Every encoded SQ8 cosine row is within half a scalar step per
    /// coordinate of its unit input. This bounds its reconstructed norm
    /// away from zero and converts the existing code scorer's dot error
    /// into a uniform cosine margin for projection pruning.
    pub(crate) fn scan_distance_error(&self, query: &QuantQuery) -> Option<f64> {
        if !matches!(self.model.config, QuantizationConfig::Sq8) || self.metric() != Metric::Cosine
        {
            return None;
        }
        let residual = 0.5 * norm2(&self.model.scale).sqrt() + 1e-9;
        let divisor = (1. - residual) * query.norm2.sqrt();
        if divisor <= 0. || !divisor.is_normal() {
            return Some(f64::INFINITY);
        }
        Some((query.sq_scan.as_ref()?.error() + 1e-10 * (1. + query.center_dot.abs())) / divisor)
    }

    /// Unit reconstruction for cosine scan bounds. Normalize in f64 before
    /// narrowing: native INT8 ranges and tiny BQ amplitudes must not change
    /// the vector whose compressed distance the bounds describe. Exceptions
    /// and degenerate records remain uncoded and are always scored.
    pub(crate) fn scan_value(&self, bytes: &[u8]) -> Option<VectorValue> {
        self.scan_dense(bytes).map(|v| codec::from_f32(&v))
    }

    pub(crate) fn scan_dense(&self, bytes: &[u8]) -> Option<Vec<f32>> {
        if self.metric() != Metric::Cosine || bytes.len() != self.record_len() || bytes[0] != 0 {
            return None;
        }
        self.scan_components(&bytes[9..])
    }

    pub(crate) fn scan_components(&self, code: &[u8]) -> Option<Vec<f32>> {
        if self.metric() != Metric::Cosine || code.len() != self.code_len() {
            return None;
        }
        let d = self.model.dimension as usize;
        let values: Vec<f64> = if let QuantizationConfig::Pq { bits, .. } = self.model.config {
            let mut values = Vec::with_capacity(d);
            for (part, centers) in self.model.centers.iter().enumerate() {
                let width = self.model.offsets[part + 1] - self.model.offsets[part];
                let c = if bits == 8 {
                    code[part] as usize
                } else {
                    nibble(code, part)
                };
                values.extend_from_slice(&centers[c * width..(c + 1) * width]);
            }
            values
        } else {
            (0..d).map(|i| self.component(code, i)).collect()
        };
        let norm = norm2(&values).sqrt();
        if !norm.is_normal() || values.iter().any(|v| !v.is_finite()) {
            return None;
        }
        Some(values.into_iter().map(|v| (v / norm) as f32).collect())
    }

    pub(crate) fn value_payload(
        &self,
        bytes: &[u8],
        file: Option<&Arc<VectorIndexFile>>,
    ) -> Result<VectorValue, QueryError> {
        if bytes.first() == Some(&1) {
            return self.exception(bytes, file);
        }
        if bytes.len() != self.record_len() || bytes[0] != 0 {
            return Err(crate::storage::error(
                crate::error::catalog::ER_GET_ERRNO,
                "corrupt compressed vector record",
            ));
        }
        let values: Vec<f32> = (0..self.model.dimension as usize)
            .map(|i| self.component(&bytes[9..], i) as f32)
            .collect();
        Ok(codec::from_f32(&values))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn configs() -> Vec<QuantizationConfig> {
        vec![
            QuantizationConfig::Sq8,
            QuantizationConfig::Sq4,
            QuantizationConfig::Pq {
                m: Some(3),
                bits: 4,
                train_samples: 32,
                iterations: 3,
            },
            QuantizationConfig::Bq,
        ]
    }

    #[test]
    fn lookup_intervals_enclose_canonical_compressed_cosine_scores() {
        for dim in [1usize, 17, 256, 769] {
            for config in configs().into_iter().chain([QuantizationConfig::Pq {
                m: Some(7),
                bits: 8,
                train_samples: 256,
                iterations: 2,
            }]) {
                if matches!(config, QuantizationConfig::Pq { m: Some(parts), .. } if parts as usize > dim)
                {
                    continue;
                }
                let values: Vec<_> = (0..300)
                    .map(|r| {
                        codec::from_f32(
                            &(0..dim)
                                .map(|j| {
                                    (((r * 37 + j * 19) % 997) as f32 - 499.)
                                        * (if r % 2 == 0 { 1e-20 } else { 1e20 })
                                })
                                .collect::<Vec<_>>(),
                        )
                    })
                    .collect();
                let mut trainer = Trainer::new(
                    config.clone(),
                    VectorDataType::Float32,
                    dim as u32,
                    Metric::Cosine,
                )
                .unwrap();
                for v in &values {
                    trainer.observe(v).unwrap();
                }
                let model = trainer.finish().unwrap().unwrap();
                let stored: Vec<_> = values
                    .iter()
                    .map(|v| model.store(v, None).unwrap())
                    .collect();
                for query in [&values[0], &values[101]] {
                    if matches!(config, QuantizationConfig::Sq4) {
                        assert!(model.prepare(query).unwrap().sq_scan.is_none());
                        assert!(model.prepare_ivf(query, false).unwrap().sq_scan.is_none());
                    }
                    let prepared = model.prepare_ivf(query, true).unwrap();
                    if matches!(config, QuantizationConfig::Sq4) {
                        assert!(!prepared.has_scan());
                    }
                    for row in &stored {
                        if let Some(lower) = model.scan_lower_bound(&row.payload, &prepared) {
                            let actual = model
                                .score_payload(&row.payload, None, query, Some(&prepared))
                                .unwrap();
                            assert!(lower <= actual, "{config:?} dim={dim}: {lower} <= {actual}");
                        }
                    }
                    if let Some(scan) = model.prepare_scan(&prepared) {
                        for group in stored.chunks(16) {
                            let rows: Vec<_> = group.iter().map(|v| v.payload.as_slice()).collect();
                            let bounds = scan.bounds(&rows);
                            for (row, (lo, hi)) in rows.iter().zip(bounds) {
                                let actual = model
                                    .score_payload(row, None, query, Some(&prepared))
                                    .unwrap();
                                assert!(
                                    lo <= actual && actual <= hi,
                                    "{config:?} dim={dim}: {lo} <= {actual} <= {hi}"
                                );
                            }
                        }
                    }
                    if let Some(error) = model.scan_distance_error(&prepared) {
                        for row in &stored {
                            if let Some(estimate) = model.scan_score(&row.payload, &prepared) {
                                let actual = model
                                    .score_payload(&row.payload, None, query, Some(&prepared))
                                    .unwrap();
                                assert!((estimate - actual).abs() <= error);
                            }
                        }
                    }
                }
            }
        }
    }
    #[test]
    fn vector_release_exception_rejects_wrong_geometry_and_nonfinite() {
        let mut trainer = Trainer::new(
            QuantizationConfig::Sq8,
            VectorDataType::Float32,
            2,
            Metric::L2,
        )
        .unwrap();
        trainer.observe(&codec::from_f32(&[0.0, 1.0])).unwrap();
        let q = trainer.finish().unwrap().unwrap();
        let (_dir, file) = crate::storage::source_audit_vector_file();
        assert!(q.exception(&[1], None).is_err());
        for value in [
            codec::from_f32(&[1.0]),
            codec::from_f32(&[f32::NAN, 1.0]),
            codec::parse_typed_text("[1,2]", VectorDataType::Int8).unwrap(),
        ] {
            let mut bytes = vec![1; 9];
            bytes.extend(value.encode());
            assert!(q.exception(&bytes, None).is_err());
            let head = file.append_quantization_blob(&value.encode()).unwrap();
            bytes.truncate(9);
            bytes[1..9].copy_from_slice(&head.to_le_bytes());
            assert!(q.exception(&bytes, Some(&file)).is_err());
        }
    }

    #[test]
    fn pq_training_compact_and_shared_samples_are_identical_and_cancellable() {
        let sample: Vec<Vec<f64>> = (0..64)
            .map(|row| {
                (0..11)
                    .map(|dim| ((row * (dim + 3)) % 101) as f64)
                    .collect()
            })
            .collect();
        assert_eq!(
            train_pq_part(&sample, 1, 10, 16, 5, true).unwrap(),
            train_pq_part(&sample, 1, 10, 16, 5, false).unwrap()
        );
        let _deadline =
            crate::engine::cancel::install_statement_deadline(std::time::Duration::from_millis(1));
        std::thread::sleep(std::time::Duration::from_millis(2));
        let snapshot = crate::engine::cancel::CancellationSnapshot::capture();
        crate::util::thread_spawn::scope(|scope| {
            scope
                .spawn(|| {
                    let _scope = snapshot.enter();
                    assert!(train_pq_part(&sample, 0, 11, 16, 5, true).is_err());
                })
                .join()
                .unwrap();
        });
    }

    #[test]
    fn pq_blocked_nearest_matches_scalar_including_ties() {
        for width in [1, 2, 3, 7, 8, 9, 17, 33, 128] {
            for k in [16, 256] {
                let centers: Vec<f64> = (0..k * width)
                    .map(|i| ((i * 7919 % 997) as f64 - 498.0) / 997.0)
                    .collect();
                let blocked = transpose_pq_centers(&centers, width);
                for row in 0..32 {
                    let values: Vec<f64> = (0..width)
                        .map(|i| ((i * 37 + row * 17) % 97) as f64 / 97.0)
                        .collect();
                    let mut expected = (f64::INFINITY, 0);
                    for (id, center) in centers.chunks_exact(width).enumerate() {
                        let distance = values
                            .iter()
                            .zip(center)
                            .map(|(x, y)| (x - y) * (x - y))
                            .sum::<f64>();
                        if distance < expected.0 {
                            expected = (distance, id);
                        }
                    }
                    assert_eq!(nearest_pq_center_portable(&values, &blocked), expected);
                    assert_eq!(nearest_pq_center(&values, &blocked), expected);
                }
                let zeros = vec![0.0; k * width];
                assert_eq!(nearest_pq_center(&vec![0.0; width], &zeros), (0.0, 0));
            }
        }
    }

    #[test]
    fn pq_screened_nearest_is_exact_across_ranges_and_narrowing_ties() {
        for width in [1, 3, 8, 17, 32, 33, 128] {
            for k in [16, 256] {
                for magnitude in [1e-150, 1e-30, 1., 1e10, 1e30, 1e150] {
                    let centers: Vec<_> = (0..k * width)
                        .map(|i| ((i * 7919 % 997) as f64 - 498.) / 997. * magnitude)
                        .collect();
                    let search = PqSearch::new(&centers, width);
                    for row in 0..16 {
                        let query: Vec<_> = (0..width)
                            .map(|j| ((j * 37 + row * 17) % 97) as f64 / 97. * magnitude)
                            .collect();
                        assert_eq!(
                            search.nearest(&query),
                            nearest_pq_center(&query, &search.exact),
                            "width={width} k={k} magnitude={magnitude}"
                        );
                    }
                }
                let query = vec![1.00000001; width];
                let mut centers = vec![1.; k * width];
                // All f32 distances tie, but only the last f64 center wins.
                centers[(k - 1) * width..].fill(1.000000011);
                let search = PqSearch::new(&centers, width);
                assert_eq!(
                    search.nearest(&query),
                    nearest_pq_center(&query, &search.exact)
                );
                assert_eq!(search.nearest(&query).1, k - 1);
                assert_eq!(
                    PqSearch::new(&vec![0.; k * width], width).nearest(&vec![0.; width]),
                    (0., 0)
                );
            }
        }
    }

    #[test]
    fn sq4_weighted_reduction_matches_scalar_with_odd_and_unaligned_codes() {
        for dimension in [1usize, 2, 7, 8, 9, 31, 128, 768, 769, 4096] {
            let mut buffer = vec![0xff; dimension.div_ceil(2) + 1];
            let code = &mut buffer[1..];
            for (i, byte) in code.iter_mut().enumerate() {
                *byte = i.wrapping_mul(71) as u8;
            }
            for magnitude in [1e-100, 1.0, 1e100] {
                let weights: Vec<_> = (0..dimension)
                    .map(|i| ((i * 13 % 119) as f64 - 59.0) * magnitude)
                    .collect();
                let reference = weights
                    .iter()
                    .enumerate()
                    .map(|(i, &w)| nibble(code, i) as f64 * w)
                    .sum::<f64>();
                for actual in [
                    sq4_weighted_dot(code, &weights),
                    sq4_weighted_dot_portable(code, &weights),
                ] {
                    assert!(
                        (actual - reference).abs() <= 1e-12 * magnitude * dimension as f64 * 15.0
                    );
                }
            }
        }
    }

    #[test]
    fn sq8_weighted_reduction_matches_scalar() {
        for dimension in [1, 7, 8, 9, 31, 128, 769, 4096] {
            let code: Vec<_> = (0..dimension).map(|i| (i * 71) as u8).collect();
            for magnitude in [1e-100, 1.0, 1e100] {
                let weights: Vec<_> = (0..dimension)
                    .map(|i| ((i * 13 % 119) as f64 - 59.0) * magnitude)
                    .collect();
                let reference = code
                    .iter()
                    .zip(&weights)
                    .map(|(&c, &w)| c as f64 * w)
                    .sum::<f64>();
                let actual = sq8_weighted_dot(&code, &weights);
                assert!((actual - reference).abs() <= 1e-12 * magnitude * dimension as f64 * 255.0);
            }
        }
    }

    #[test]
    fn pq_reservoir_skips_preserve_samples_models_and_failed_input_state() {
        for metric in [Metric::L2, Metric::Cosine, Metric::Dot] {
            let config = QuantizationConfig::Pq {
                m: Some(3),
                bits: 4,
                train_samples: 32,
                iterations: 2,
            };
            let mut fast =
                Trainer::new(config.clone(), VectorDataType::Float32, 7, metric).unwrap();
            let mut reference = Trainer::new(config, VectorDataType::Float32, 7, metric).unwrap();
            for row in 0..257 {
                let value = codec::from_f32(
                    &(0..7)
                        .map(|j| ((row * 17 + j * 31) % 113) as f32 / 113. - 0.5)
                        .collect::<Vec<_>>(),
                );
                fast.observe(&value).unwrap();
                reference.observe_materialized(&value).unwrap();
            }
            let invalid = codec::from_f32(&[f32::NAN; 7]);
            assert!(fast.observe(&invalid).is_err());
            assert!(reference.observe_materialized(&invalid).is_err());
            assert_eq!(fast.count, reference.count);
            assert_eq!(fast.random, reference.random);
            assert_eq!(fast.sample, reference.sample);
            assert_eq!(
                fast.finish().unwrap().unwrap().serialize(None).unwrap(),
                reference
                    .finish()
                    .unwrap()
                    .unwrap()
                    .serialize(None)
                    .unwrap()
            );
        }
    }

    #[test]
    fn cached_navigation_norms_preserve_scores_and_exception_fallbacks() {
        for dimension in [31usize, 128, 768, 769] {
            for metric in [Metric::L2, Metric::Cosine, Metric::Dot] {
                for config in configs() {
                    let rows: Vec<_> = (0..32)
                        .map(|row| {
                            codec::from_f32(
                                &(0..dimension)
                                    .map(|j| ((row * 17 + j * 31) % 113) as f32 / 113. - 0.5)
                                    .collect::<Vec<_>>(),
                            )
                        })
                        .collect();
                    let mut trainer = Trainer::new(
                        config.clone(),
                        VectorDataType::Float32,
                        dimension as u32,
                        metric,
                    )
                    .unwrap();
                    for row in &rows {
                        trainer.observe(row).unwrap();
                    }
                    let model = trainer.finish().unwrap().unwrap();
                    let plain = model.prepare_navigation(&rows[13], false).unwrap();
                    let cached = model.prepare_navigation(&rows[13], true).unwrap();
                    let mut records: Vec<_> = rows[..8]
                        .iter()
                        .map(|row| model.store(row, None).unwrap().payload)
                        .collect();
                    // Legacy auxiliary words and lossless exceptions retain
                    // their canonical fallbacks in mixed four-row batches.
                    records[4][1..9].fill(0);
                    records[5] = vec![1; 9];
                    records[5].extend(rows[5].encode());
                    for block in records.chunks_exact(4) {
                        let original = std::array::from_fn(|j| block[j].as_slice());
                        let expected = model
                            .navigation_scores4(original, None, &rows[13], Some(&plain))
                            .unwrap();
                        let mut normalized = block.to_vec();
                        for record in &mut normalized {
                            model.cache_navigation_norm(record);
                        }
                        let payloads = std::array::from_fn(|j| normalized[j].as_slice());
                        let batch = model
                            .navigation_scores4(payloads, None, &rows[13], Some(&cached))
                            .unwrap();
                        for j in 0..4 {
                            let single = model
                                .navigation_score_payload(
                                    payloads[j],
                                    None,
                                    &rows[13],
                                    Some(&cached),
                                )
                                .unwrap();
                            let tolerance = 1e-12 * expected[j].abs().max(1.);
                            assert!((single - expected[j]).abs() <= tolerance,
                                "{config:?} {metric:?} d={dimension} j={j}: single={single} batch={} expected={}", batch[j], expected[j]);
                            assert!(
                                (batch[j] - expected[j]).abs() <= tolerance,
                                "{config:?} {metric:?} d={dimension} j={j}: batch={} expected={}",
                                batch[j],
                                expected[j]
                            );
                        }
                        if metric != Metric::Cosine {
                            assert_eq!(normalized, block);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn pq_navigation_direct_tables_bound_narrowing_and_keep_extreme_fallbacks() {
        for metric in [Metric::Cosine, Metric::Dot] {
            for magnitude in [1e-30f32, 1., 1e30] {
                let rows: Vec<_> = (0..32)
                    .map(|row| {
                        codec::from_f32(
                            &(0..128)
                                .map(|j| {
                                    (((row * 17 + j * 31) % 113) as f32 / 113. - 0.5) * magnitude
                                })
                                .collect::<Vec<_>>(),
                        )
                    })
                    .collect();
                let mut trainer = Trainer::new(
                    QuantizationConfig::Pq {
                        m: Some(16),
                        bits: 4,
                        train_samples: 32,
                        iterations: 2,
                    },
                    VectorDataType::Float32,
                    128,
                    metric,
                )
                .unwrap();
                for row in &rows {
                    trainer.observe(row).unwrap();
                }
                let model = trainer.finish().unwrap().unwrap();
                let prepared = model.prepare_navigation(&rows[13], false).unwrap();
                let canonical = model.prepare(&rows[13]).unwrap();
                if metric == Metric::Cosine || magnitude == 1. {
                    assert!(!prepared.pq_scan.is_empty());
                    assert!(prepared.lut.is_empty());
                } else {
                    assert!(prepared.pq_scan.is_empty());
                }
                for row in &rows[..8] {
                    let stored = model.store(row, None).unwrap();
                    let expected = model
                        .score_payload(&stored.payload, None, &rows[13], Some(&canonical))
                        .unwrap();
                    let actual = model
                        .navigation_score_payload(&stored.payload, None, &rows[13], Some(&prepared))
                        .unwrap();
                    let norm = f64::from_le_bytes(stored.payload[1..9].try_into().unwrap());
                    let error = if prepared.pq_scan.is_empty() {
                        0.
                    } else if metric == Metric::Cosine {
                        prepared.pq_error / (prepared.norm2 * norm).sqrt()
                    } else {
                        prepared.pq_error
                    };
                    assert!(
                        (actual - expected).abs() <= error + 1e-10 * expected.abs().max(1.),
                        "{metric:?} magnitude={magnitude}: {actual} vs {expected}, bound={error}"
                    );
                }
                let zero = codec::from_f32(&[0.; 128]);
                assert!(model
                    .prepare_navigation(&zero, false)
                    .unwrap()
                    .pq_scan
                    .is_empty());
            }
        }
    }

    #[test]
    fn zero_reconstruction_models_keep_training_row_validation() {
        for config in [
            QuantizationConfig::Sq8,
            QuantizationConfig::Sq4,
            QuantizationConfig::Bq,
        ] {
            let mut trainer =
                Trainer::new(config, VectorDataType::Float32, 2, Metric::Cosine).unwrap();
            for values in [[1., 0.], [0., 1.], [0., 0.]] {
                trainer.observe(&codec::from_f32(&values)).unwrap();
            }
            let model = trainer.finish().unwrap().unwrap();
            assert!(!model.training_rows_encodable());
            assert!(model.encode(&codec::from_f32(&[0., 0.])).is_none());
        }
    }

    #[test]
    fn navigation_code_scores_respect_weight_error_and_payload_fallbacks() {
        for dimension in [1usize, 7, 8, 31, 768, 769, 1025] {
            for metric in [Metric::L2, Metric::Cosine, Metric::Dot] {
                for config in [
                    QuantizationConfig::Sq8,
                    QuantizationConfig::Sq4,
                    QuantizationConfig::Bq,
                    QuantizationConfig::Pq {
                        m: Some(dimension.min(3) as u32),
                        bits: 4,
                        train_samples: 32,
                        iterations: 2,
                    },
                    QuantizationConfig::Pq {
                        m: Some(dimension.min(3) as u32),
                        bits: 8,
                        train_samples: 256,
                        iterations: 2,
                    },
                ] {
                    let count = if matches!(config, QuantizationConfig::Pq { bits: 8, .. }) {
                        256
                    } else {
                        32
                    };
                    let rows: Vec<_> = (0..count)
                        .map(|row| {
                            codec::from_f32(
                                &(0..dimension)
                                    .map(|j| ((row * 17 + j * 31) % 113) as f32 / 113. - 0.5)
                                    .collect::<Vec<_>>(),
                            )
                        })
                        .collect();
                    let mut trainer = Trainer::new(
                        config.clone(),
                        VectorDataType::Float32,
                        dimension as u32,
                        metric,
                    )
                    .unwrap();
                    for row in &rows {
                        trainer.observe(row).unwrap();
                    }
                    let model = trainer.finish().unwrap().unwrap();
                    if model.training_rows_encodable() {
                        assert!(rows.iter().all(|row| model.encode(row).is_some()));
                    }
                    let prepared = model.prepare_navigation(&rows[13], false).unwrap();
                    let stored: Vec<_> = rows[..4]
                        .iter()
                        .map(|row| model.store(row, None).unwrap())
                        .collect();
                    let batch = model
                        .navigation_scores4(
                            std::array::from_fn(|j| stored[j].payload.as_slice()),
                            None,
                            &rows[13],
                            Some(&prepared),
                        )
                        .unwrap();
                    for (j, row) in stored.iter().enumerate() {
                        let canonical = model
                            .score_payload(&row.payload, None, &rows[13], Some(&prepared))
                            .unwrap();
                        let actual = model
                            .navigation_score_payload(
                                &row.payload,
                                None,
                                &rows[13],
                                Some(&prepared),
                            )
                            .unwrap();
                        let norm = f64::from_le_bytes(row.payload[1..9].try_into().unwrap());
                        let mut error = prepared.sq_scan.as_ref().map_or(0., |w| w.error());
                        if !prepared.pq_scan.is_empty() {
                            error += prepared.pq_error;
                        }
                        if let Some(w) = &prepared.bq_scan {
                            let offset = 9 + dimension.div_ceil(8);
                            let amplitude = f64::from_le_bytes(
                                row.payload[offset..offset + 8].try_into().unwrap(),
                            );
                            error = amplitude.abs() * 2. / 255. * w.error();
                        }
                        if metric == Metric::Cosine && norm > 0. {
                            error /= (prepared.norm2 * norm).sqrt();
                        }
                        let tolerance = error + 1e-10 * canonical.abs().max(1.);
                        assert!((actual - canonical).abs() <= tolerance, "{config:?} {metric:?} d={dimension}: {actual} vs {canonical} bound={tolerance}");
                        assert!((batch[j] - actual).abs() <= tolerance);
                    }
                    assert!(model
                        .navigation_score_payload(&[], None, &rows[13], Some(&prepared))
                        .is_err());
                    let mut exception = vec![1; 9];
                    exception.extend(rows[7].encode());
                    let expected = model
                        .score_payload(&exception, None, &rows[13], Some(&prepared))
                        .unwrap();
                    assert_eq!(
                        model
                            .navigation_score_payload(&exception, None, &rows[13], Some(&prepared))
                            .unwrap(),
                        expected
                    );
                }
            }
        }
    }

    #[test]
    fn sq4_batch4_preserves_portable_bits_for_alignment_and_tails() {
        for n in [0usize, 1, 7, 8, 9, 31, 32, 33, 127, 768, 769, 1536] {
            for prefix in 0..8 {
                let storage: [Vec<u8>; 4] = std::array::from_fn(|j| {
                    let mut bytes = vec![0; prefix + j];
                    bytes.extend((0..n.div_ceil(2)).map(|i| (i * 71 + j * 13) as u8));
                    bytes
                });
                let rows = std::array::from_fn(|j| &storage[j][prefix + j..]);
                for magnitude in [0., -0., f64::MIN_POSITIVE, 1e-200, 1., 1e100] {
                    let weights: Vec<_> = (0..n)
                        .map(|i| ((i * 7919 % 997) as f64 - 498.) / 997. * magnitude)
                        .collect();
                    let actual = sq4_weighted_dot_batch4(rows, &weights);
                    for j in 0..4 {
                        let single = sq4_weighted_dot(rows[j], &weights);
                        assert_eq!(actual[j].to_bits(), single.to_bits(), "n={n} row={j}");
                        #[cfg(target_arch = "aarch64")]
                        assert_eq!(
                            single.to_bits(),
                            sq4_weighted_dot_portable(rows[j], &weights).to_bits()
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn sq8_batch4_preserves_single_row_bits_for_alignment_and_tails() {
        for n in [0, 1, 7, 8, 9, 31, 32, 33, 127, 768, 769, 1536] {
            for prefix in 0..8 {
                let storage: [Vec<u8>; 4] = std::array::from_fn(|j| {
                    let mut bytes = vec![0; prefix + j];
                    bytes.extend((0..n).map(|i| (i * 71 + j * 13) as u8));
                    bytes
                });
                let rows = std::array::from_fn(|j| &storage[j][prefix + j..]);
                for magnitude in [0.0, -0.0, f64::MIN_POSITIVE, 1e-200, 1.0, 1e100] {
                    let weights = (0..n)
                        .map(|i| ((i * 7919 % 997) as f64 - 498.0) / 997.0 * magnitude)
                        .collect::<Vec<_>>();
                    let actual = sq8_weighted_dot_batch4(rows, &weights);
                    for j in 0..4 {
                        assert_eq!(
                            actual[j].to_bits(),
                            sq8_weighted_dot(rows[j], &weights).to_bits(),
                            "n={n} prefix={prefix} row={j}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn sq8_scan_scores_track_the_wide_scorer() {
        for metric in [Metric::Cosine, Metric::Dot, Metric::L2] {
            let dim = 97usize;
            let mut trainer = Trainer::new(
                QuantizationConfig::Sq8,
                VectorDataType::Float32,
                dim as u32,
                metric,
            )
            .unwrap();
            let rows: Vec<VectorValue> = (0..64)
                .map(|r| {
                    codec::from_f32(
                        &(0..dim)
                            .map(|j| (((r * 31 + j * 17) % 101) as f32 - 50.0) / 25.0)
                            .collect::<Vec<_>>(),
                    )
                })
                .collect();
            for value in &rows {
                trainer.observe(value).unwrap();
            }
            let quant = trainer.finish().unwrap().unwrap();
            let stored: Vec<_> = rows.iter().map(|v| quant.store(v, None).unwrap()).collect();
            for query in rows.iter().step_by(7) {
                let prepared = quant.prepare(query).unwrap();
                for chunk in stored.chunks_exact(4) {
                    let records = [0, 1, 2, 3].map(|i| chunk[i].payload.as_slice());
                    let wide = quant
                        .score_payloads4(records, None, query, Some(&prepared))
                        .unwrap();
                    let fast = quant
                        .scan_payloads4(records, None, query, Some(&prepared))
                        .unwrap();
                    for (f, w) in fast.iter().zip(wide) {
                        if metric == Metric::L2 {
                            assert_eq!(f.to_bits(), w.to_bits(), "L2 keeps the wide scorer");
                        } else {
                            // DOT moves by at most the kernel's bound; every
                            // deviation is far below SQ8's own error.
                            let bound = prepared.sq_scan.as_ref().unwrap().error();
                            if metric == Metric::Dot {
                                assert!((f - w).abs() <= bound * (1.0 + 1e-6) + 1e-9, "{f} {w}");
                            }
                            assert!(
                                (f - w).abs() <= 1e-3 * w.abs().max(1.0),
                                "{metric:?} {f} {w}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn batched_payload_scores_preserve_types_models_and_legacy_records() {
        for datatype in [
            VectorDataType::Float32,
            VectorDataType::Float16,
            VectorDataType::BFloat16,
            VectorDataType::Int8,
        ] {
            for metric in [Metric::L2, Metric::Cosine, Metric::Dot] {
                for config in configs() {
                    let mut trainer = Trainer::new(config, datatype, 33, metric).unwrap();
                    let values: Vec<_> = (0..32)
                        .map(|row| {
                            codec::parse_typed_text(
                                &format!(
                                    "[{}]",
                                    (0..33)
                                        .map(|j| ((row * (j + 3) + j * j) % 39 - 19).to_string())
                                        .collect::<Vec<_>>()
                                        .join(",")
                                ),
                                datatype,
                            )
                            .unwrap()
                        })
                        .collect();
                    for value in &values {
                        trainer.observe(value).unwrap();
                    }
                    let quant = trainer.finish().unwrap().unwrap();
                    let mut stored: Vec<_> = values
                        .iter()
                        .take(4)
                        .map(|v| quant.store(v, None).unwrap())
                        .collect();
                    for legacy in [false, true] {
                        if legacy {
                            for row in &mut stored {
                                if row.payload[0] == 0 {
                                    row.payload[1..9].fill(0);
                                }
                            }
                        }
                        for zero in [false, true] {
                            let query = codec::from_f32(
                                &(0..33)
                                    .map(|j| if zero { 0.0 } else { j as f32 * 0.13 - 2.1 })
                                    .collect::<Vec<_>>(),
                            );
                            let prepared = quant.prepare(&query).unwrap();
                            let rows = std::array::from_fn(|j| stored[j].payload.as_slice());
                            for probe in [None, Some(&prepared)] {
                                let actual =
                                    quant.score_payloads4(rows, None, &query, probe).unwrap();
                                let scan = quant.scan_payloads4(rows, None, &query, probe).unwrap();
                                for j in 0..4 {
                                    let reference =
                                        quant.score_payload(rows[j], None, &query, probe).unwrap();
                                    assert_eq!(
                                        actual[j].to_bits(),
                                        reference.to_bits(),
                                        "{datatype:?} {metric:?} {} legacy={legacy} zero={zero}",
                                        quant.name()
                                    );
                                    let reference = if prepared.has_scan() && probe.is_some() {
                                        quant.scan_score(rows[j], &prepared).unwrap_or(reference)
                                    } else {
                                        reference
                                    };
                                    assert_eq!(scan[j].to_bits(), reference.to_bits(),
                                        "scan {datatype:?} {metric:?} {} legacy={legacy} zero={zero}", quant.name());
                                }
                            }
                        }
                    }
                    let bad = [2u8; 3];
                    let query = codec::from_f32(&vec![1.0; 33]);
                    let prepared = quant.prepare(&query).unwrap();
                    let expected = quant
                        .score_payload(&bad, None, &query, Some(&prepared))
                        .unwrap_err();
                    let actual = quant
                        .score_payloads4([&bad, &bad, &bad, &bad], None, &query, Some(&prepared))
                        .unwrap_err();
                    assert_eq!(actual.code(), expected.code());
                }
            }
        }
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn sq8_wide_kernels_preserve_portable_bits_for_every_isa() {
        let have_avx2 = std::is_x86_feature_detected!("avx2");
        let have_avx512 = std::is_x86_feature_detected!("avx512f");
        for dimension in [8, 9, 15, 16, 17, 33, 768, 769] {
            let bytes: Vec<u8> = (0..dimension + 3).map(|i| (i * 37 + 11) as u8).collect();
            let rows = [
                &bytes[0..dimension],
                &bytes[1..dimension + 1],
                &bytes[2..dimension + 2],
                &bytes[3..dimension + 3],
            ];
            let weights: Vec<f64> = (0..dimension)
                .map(|i| ((i * 7919 % 997) as f64 - 498.0) / 997.0 * 1e-3)
                .collect();
            let want = rows.map(|row| sq8_weighted_dot_portable(row, &weights).to_bits());
            // SAFETY: each kernel runs only when the CPU supports it.
            unsafe {
                if have_avx2 {
                    assert_eq!(
                        sq8_weighted_dot_batch4_avx2(rows, &weights).map(f64::to_bits),
                        want
                    );
                    assert_eq!(sq8_weighted_dot_avx2(rows[1], &weights).to_bits(), want[1]);
                }
                if have_avx512 {
                    assert_eq!(
                        sq8_weighted_dot_batch4_avx512(rows, &weights).map(f64::to_bits),
                        want
                    );
                    assert_eq!(
                        sq8_weighted_dot_avx512(rows[2], &weights).to_bits(),
                        want[2]
                    );
                }
            }
            assert_eq!(
                sq8_weighted_dot_batch4(rows, &weights).map(f64::to_bits),
                want
            );
        }
    }

    #[test]
    #[cfg(target_arch = "x86_64")]
    fn sq8_avx2_preserves_portable_bits_with_unaligned_codes_and_tails() {
        for dimension in [
            0, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 127, 768, 769, 1536,
        ] {
            for prefix in 0..32 {
                let mut bytes = vec![0; prefix + dimension];
                for (index, value) in bytes[prefix..].iter_mut().enumerate() {
                    *value = (index * 71 + prefix * 13) as u8;
                }
                let code = &bytes[prefix..];
                for magnitude in [0.0, -0.0, f64::MIN_POSITIVE, 1e-200, 1.0, 1e100] {
                    let weights = (0..dimension)
                        .map(|i| ((i * 7919 % 997) as f64 - 498.0) / 997.0 * magnitude)
                        .collect::<Vec<_>>();
                    assert_eq!(
                        sq8_weighted_dot(code, &weights).to_bits(),
                        sq8_weighted_dot_portable(code, &weights).to_bits(),
                        "dimension={dimension} prefix={prefix} magnitude={magnitude}"
                    );
                }
            }
        }
        // Invalid internal shape retains the established bounded fallback.
        for code_len in [0, 1, 7, 8, 9, 17] {
            for weight_len in [0, 1, 7, 8, 9, 17] {
                let code = vec![255; code_len];
                let weights = vec![0.37; weight_len];
                assert_eq!(
                    sq8_weighted_dot(&code, &weights).to_bits(),
                    sq8_weighted_dot_portable(&code, &weights).to_bits()
                );
            }
        }
    }

    #[test]
    fn quantized_asymmetric_scores_match_scalar_reconstruction() {
        for datatype in [
            VectorDataType::Float32,
            VectorDataType::Float16,
            VectorDataType::BFloat16,
            VectorDataType::Int8,
        ] {
            for metric in [Metric::L2, Metric::Cosine, Metric::Dot] {
                for config in configs() {
                    let mut trainer = Trainer::new(config, datatype, 7, metric).unwrap();
                    let values: Vec<_> = (0..32)
                        .map(|row| {
                            codec::parse_typed_text(
                                &format!(
                                    "[{}]",
                                    (0..7)
                                        .map(|j| ((row * (j + 3) + j * j) % 39 - 19).to_string())
                                        .collect::<Vec<_>>()
                                        .join(",")
                                ),
                                datatype,
                            )
                            .unwrap()
                        })
                        .collect();
                    for value in &values {
                        trainer.observe(value).unwrap();
                    }
                    let q = trainer.finish().unwrap().unwrap();
                    let query =
                        codec::parse_text("[0.25,1.125,-3.5,2.75,4.25,-0.125,6.5]").unwrap();
                    let prepared = q.prepare(&query).unwrap();
                    let mut encoded = 0;
                    for value in values {
                        if let Some(code) = q.encode(&value) {
                            encoded += 1;
                            assert_eq!(code.len(), q.code_len());
                            // This reference uses scalar geometry, independently of the PQ/BQ LUTs.
                            let source = dense(&query, metric);
                            let reconstructed: Vec<_> =
                                (0..7).map(|i| q.component(&code, i)).collect();
                            let reference = match metric {
                                Metric::L2 => source
                                    .iter()
                                    .zip(&reconstructed)
                                    .map(|(a, b)| (a - b).powi(2))
                                    .sum(),
                                Metric::Dot => -source
                                    .iter()
                                    .zip(&reconstructed)
                                    .map(|(a, b)| a * b)
                                    .sum::<f64>(),
                                Metric::Cosine => {
                                    1.0 - (source
                                        .iter()
                                        .zip(&reconstructed)
                                        .map(|(a, b)| a * b)
                                        .sum::<f64>()
                                        / (norm2(&source) * norm2(&reconstructed)).sqrt())
                                    .clamp(-1.0, 1.0)
                                }
                                _ => unreachable!(),
                            };
                            let mut stored = q.store(&value, None).unwrap();
                            let payload_score = q
                                .score_payload(&stored.payload, None, &query, Some(&prepared))
                                .unwrap();
                            assert!((payload_score - reference).abs() <= 1e-10 * reference.abs().max(1.0), "payload {datatype:?} {metric:?} {}: {payload_score} != {reference}", q.name());
                            if matches!(q.model.config, QuantizationConfig::Sq4)
                                && metric == Metric::Cosine
                            {
                                assert!(
                                    f64::from_le_bytes(stored.payload[1..9].try_into().unwrap())
                                        > 0.0
                                );
                                stored.payload[1..9].fill(0);
                                let legacy = q
                                    .score_payload(&stored.payload, None, &query, Some(&prepared))
                                    .unwrap();
                                assert!(
                                    (legacy - reference).abs() <= 1e-10 * reference.abs().max(1.0)
                                );
                            }
                            let actual = q.score(&code, &prepared);
                            assert!(
                                (actual - reference).abs() <= 1e-10 * reference.abs().max(1.0),
                                "{datatype:?} {metric:?} {}: {actual} != {reference}",
                                q.name()
                            );
                        }
                    }
                    assert!(encoded >= 24);
                }
            }
        }
    }
    #[test]
    fn bq_preserves_amplitude_for_l2_and_dot() {
        for metric in [Metric::L2, Metric::Dot] {
            let mut trainer =
                Trainer::new(QuantizationConfig::Bq, VectorDataType::Float32, 3, metric).unwrap();
            let values: Vec<_> = (1..=32)
                .map(|n| codec::parse_text(&format!("[{n},{n},{n}]")).unwrap())
                .collect();
            for v in &values {
                trainer.observe(v).unwrap();
            }
            let q = trainer.finish().unwrap().unwrap();
            let query = codec::parse_text("[31,31,31]").unwrap();
            let prepared = q.prepare(&query).unwrap();
            let a = q.score(&q.encode(&values[0]).unwrap(), &prepared);
            let b = q.score(&q.encode(&values[30]).unwrap(), &prepared);
            assert!(b < a, "{metric:?}: {a}, {b}");
        }
    }
    #[test]
    fn sq_outliers_use_lossless_exceptions_and_pq_waits_for_training() {
        let mut trainer = Trainer::new(
            QuantizationConfig::Sq4,
            VectorDataType::Float32,
            3,
            Metric::L2,
        )
        .unwrap();
        trainer
            .observe(&codec::parse_text("[1,1,1]").unwrap())
            .unwrap();
        let q = trainer.finish().unwrap().unwrap();
        let value = codec::parse_text("[2,3,4]").unwrap();
        let stored = q.store(&value, None).unwrap();
        assert_eq!(stored.payload[0], 1);
        assert_eq!(q.value_payload(&stored.payload, None).unwrap(), value);
        let mut trainer = Trainer::new(
            QuantizationConfig::Pq {
                m: Some(2),
                bits: 8,
                train_samples: 256,
                iterations: 2,
            },
            VectorDataType::Float32,
            3,
            Metric::Dot,
        )
        .unwrap();
        trainer.observe(&value).unwrap();
        assert!(trainer.finish().unwrap().is_none());
    }
}

#[cfg(test)]
mod failure_tests {
    use super::*;
    #[test]
    fn quantizer_cancellation_and_failed_admission_release_memory() {
        let before = crate::engine::executor::mem_budget::controlled_memory_snapshot().0;
        crate::engine::executor::mem_budget::with_test_effective_memory_limit(1024 * 1024, || {
            let error = Trainer::new(
                QuantizationConfig::Sq8,
                VectorDataType::Int8,
                65532,
                Metric::L2,
            )
            .unwrap_err();
            assert!(error.is(crate::error::catalog::ER_OUTOFMEMORY));
        });
        assert_eq!(
            crate::engine::executor::mem_budget::controlled_memory_snapshot().0,
            before
        );
        let mut trainer = Trainer::new(
            QuantizationConfig::Bq,
            VectorDataType::Float32,
            3,
            Metric::L2,
        )
        .unwrap();
        let token = crate::engine::cancel::QueryCancelToken::noop().fork_local();
        {
            let _scope = crate::engine::cancel::enter(token.clone());
            token.cancel_local();
            assert!(trainer
                .observe(&codec::parse_text("[1,2,3]").unwrap())
                .unwrap_err()
                .is(crate::error::catalog::ER_QUERY_INTERRUPTED));
        }
        trainer
            .observe(&codec::parse_text("[1,2,3]").unwrap())
            .unwrap();
        drop(trainer.finish().unwrap());
        assert_eq!(
            crate::engine::executor::mem_budget::controlled_memory_snapshot().0,
            before
        );
    }
}

#[cfg(test)]
mod subnormal_probes {
    use super::*;
    #[test]
    fn bq_code_to_code_probe_retains_subnormal_amplitudes() {
        let mut trainer = Trainer::new(
            QuantizationConfig::Bq,
            VectorDataType::Float32,
            129,
            Metric::L2,
        )
        .unwrap();
        let mut values = vec![0.0; 129];
        values[0] = f32::from_bits(1);
        let a = codec::from_f32(&values);
        values[0] = -values[0];
        let b = codec::from_f32(&values);
        trainer.observe(&a).unwrap();
        trainer.observe(&b).unwrap();
        let q = trainer.finish().unwrap().unwrap();
        let stored = q.store(&a, None).unwrap();
        let query = q.prepare_payload(&stored.payload, None).unwrap();
        assert!(query.values.iter().any(|x| *x != 0.0));
        assert_eq!(q.score(&q.encode(&a).unwrap(), &query), 0.0);
        assert!(q.score(&q.encode(&b).unwrap(), &query) > 0.0);
    }
}

#[cfg(test)]
mod calibration_regressions {
    use super::*;
    #[test]
    fn sq_calibration_encodes_every_observed_finite_endpoint() {
        let dim = 1536;
        let mut random = 0x1357_2468_ace0_0123u64;
        let values: Vec<_> = (0..257)
            .map(|_| {
                let v: Vec<_> = (0..dim)
                    .map(|j| {
                        random ^= random << 13;
                        random ^= random >> 7;
                        random ^= random << 17;
                        ((random >> 32) as f64 / u32::MAX as f64 * 2.0 - 1.0
                            + if j % 17 == 0 { 1000.0 } else { 0.0 }) as f32
                    })
                    .collect();
                codec::from_f32(&v)
            })
            .collect();
        for metric in [Metric::L2, Metric::Cosine, Metric::Dot] {
            for config in [QuantizationConfig::Sq8, QuantizationConfig::Sq4] {
                let mut trainer =
                    Trainer::new(config, VectorDataType::Float32, dim, metric).unwrap();
                for value in &values {
                    trainer.observe(value).unwrap();
                }
                let quantizer = trainer.finish().unwrap().unwrap();
                for (row, value) in values.iter().enumerate() {
                    assert!(
                        quantizer.encode(value).is_some(),
                        "{} {metric:?} rejected build row {row}",
                        quantizer.name()
                    );
                }
            }
        }
    }
    #[test]
    fn initial_cosine_exceptions_do_not_invalidate_the_new_model() {
        let dim = 1024;
        let mut trainer = Trainer::new(
            QuantizationConfig::Sq4,
            VectorDataType::Float32,
            dim,
            Metric::Cosine,
        )
        .unwrap();
        for axis in 0..dim as usize {
            let mut v = vec![0.0; dim as usize];
            v[axis] = 1.0;
            trainer.observe(&codec::from_f32(&v)).unwrap();
        }
        let dense = codec::from_f32(&vec![1.0; dim as usize]);
        for _ in 0..100 {
            trainer.observe(&dense).unwrap();
        }
        let quantizer = trainer.finish().unwrap().unwrap();
        assert!(quantizer.encode(&dense).is_none());
        let mut index = super::super::native_ivf::NativeIvf::new(
            VectorDataType::Float32,
            dim,
            Metric::Cosine,
            super::super::ivf::IvfParams::default(),
            None,
        )
        .unwrap();
        index.set_quantizer(true, Some(quantizer), 1);
        for axis in 0..dim as usize {
            let mut v = vec![0.0; dim as usize];
            v[axis] = 1.0;
            index
                .insert(
                    crate::storage::RowId {
                        page_id: axis as u32,
                        slot_id: 0,
                    },
                    codec::from_f32(&v),
                )
                .unwrap();
        }
        for row in 0..100 {
            index
                .insert(
                    crate::storage::RowId {
                        page_id: dim + row,
                        slot_id: 0,
                    },
                    dense.clone(),
                )
                .unwrap();
        }
        assert!(index.is_valid());
        assert_eq!(index.quantization_stats().2, 100);
    }
}

/// An untrained compressed index persists exact exceptions in the same container
/// format used by a trained model. It remains a complete index while training waits.
pub(crate) fn store_untrained(
    value: &VectorValue,
    file: Option<&Arc<VectorIndexFile>>,
) -> Result<VectorValue, QueryError> {
    let Some(file) = file else {
        return Ok(value.clone());
    };
    let length = file.native_payload_bytes()?;
    if length < 9 {
        return Err(super::persistence::corrupt());
    }
    let head = file.append_quantization_blob(&value.encode())?;
    let mut payload = vec![0; length];
    payload[0] = 1;
    payload[1..9].copy_from_slice(&head.to_le_bytes());
    Ok(VectorValue::new(
        VectorDataType::Int8,
        length as u32,
        payload,
    ))
}

pub(crate) fn load_untrained(
    payload: &[u8],
    file: &Arc<VectorIndexFile>,
    datatype: VectorDataType,
    dimension: u32,
) -> Result<VectorValue, QueryError> {
    if payload.len() < 9 || payload[0] != 1 {
        return Err(super::persistence::corrupt());
    }
    let head = u64::from_le_bytes(
        payload[1..9]
            .try_into()
            .map_err(|_| super::persistence::corrupt())?,
    );
    let bytes = file.read_quantization_blob(head, datatype.payload_len(dimension) + 12)?;
    let value = VectorValue::decode(&bytes).ok_or_else(super::persistence::corrupt)?;
    codec::validate_internal(&value)?;
    if value.datatype != datatype || value.dimension != dimension {
        return Err(super::persistence::corrupt());
    }
    Ok(value)
}
