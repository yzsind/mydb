//! Exact IVF scanning with an optional low-rank cosine projection.
//! A leading block of coordinates bounds every row. Only rows that can
//! reach the current top-k threshold need the trailing block or exact payload.
use super::distance::{dot_i8, dot_i8_batch4_ptrs, Metric};
use super::ivf_projection::{Projection, TILE};
use super::scan_codes::{f32_at_least, ScanCodec, ScanQuery};
use crate::types::QueryError;

// First coordinate followed by (scale, quantization error, tail norm) for each block.
const HEADER: usize = 7 * 4;
const VERSION: u8 = 5;
const BANDED_VERSION: u8 = 7;
const PREFIX_HEADER: usize = 5 * 4;
const TAIL_HEADER: usize = 3 * 4;

#[derive(Debug, Clone, Copy)]
pub(super) struct Bands {
    prefix: usize,
    head: usize,
}

impl Bands {
    fn split(self) -> bool {
        self.prefix < self.head
    }
}

#[derive(Debug)]
pub(super) enum IvfCodec {
    Affine(ScanCodec),
    Projected(Projection, Bands),
}
pub(super) enum IvfQuery {
    Affine(ScanQuery),
    Projected(ProjectedQuery),
}

impl IvfCodec {
    pub(super) fn train<T: AsRef<[f32]>, I: Iterator<Item = T> + Clone>(
        dim: usize,
        metric: Metric,
        sample: I,
    ) -> Option<Self> {
        if metric == Metric::Cosine {
            if let Some(codec) = Self::train_projected(dim, sample.clone()) {
                return Some(codec);
            }
        }
        ScanCodec::train(dim, metric, sample).map(Self::Affine)
    }

    /// A projection is useful only when the training rows have a compact
    /// spectrum. Compressed indexes keep their full scan otherwise.
    pub(super) fn train_projected<T: AsRef<[f32]>>(
        dim: usize,
        sample: impl Iterator<Item = T>,
    ) -> Option<Self> {
        #[cfg(target_os = "macos")]
        {
            let trained = Projection::train(dim, sample);
            if let Some((p, first)) = trained {
                let prefix = if first >= 96 {
                    (first * 3 / 4) / 32 * 32
                } else {
                    first
                };
                return Some(Self::Projected(
                    p,
                    Bands {
                        prefix,
                        head: first,
                    },
                ));
            }
        }
        #[cfg(not(target_os = "macos"))]
        let _ = (dim, sample);
        None
    }
    pub(super) fn dimension(&self) -> usize {
        match self {
            Self::Affine(c) => c.dimension(),
            Self::Projected(p, _) => p.dimension(),
        }
    }
    pub(super) fn record_len(&self) -> usize {
        match self {
            Self::Affine(c) => c.record_len(),
            Self::Projected(p, bands) => {
                let header = if bands.split() {
                    PREFIX_HEADER + TAIL_HEADER
                } else {
                    HEADER
                };
                header + p.rank() + 1
            }
        }
    }
    pub(super) fn first_pass_len(&self) -> usize {
        match self {
            Self::Affine(c) => c.record_len(),
            Self::Projected(_, bands) if bands.split() => PREFIX_HEADER + bands.prefix,
            Self::Projected(_, bands) => HEADER + bands.head,
        }
    }
    pub(super) fn allocated_bytes(&self) -> usize {
        match self {
            Self::Affine(c) => c.allocated_bytes(),
            Self::Projected(p, _) => p.allocated_bytes() + std::mem::size_of::<Self>(),
        }
    }
    pub(super) fn serialize(&self) -> Vec<u8> {
        match self {
            Self::Affine(c) => c.serialize(),
            Self::Projected(p, bands) => {
                let mut bytes = vec![if bands.split() {
                    BANDED_VERSION
                } else {
                    VERSION
                }];
                bytes.extend_from_slice(&(bands.head as u32).to_le_bytes());
                if bands.split() {
                    bytes.extend_from_slice(&(bands.prefix as u32).to_le_bytes());
                }
                bytes.extend(p.serialize());
                bytes
            }
        }
    }
    pub(super) fn deserialize(bytes: &[u8]) -> Result<Self, QueryError> {
        if matches!(bytes.first(), Some(&VERSION | &BANDED_VERSION)) {
            let corrupt = super::persistence::corrupt;
            let first = u32::from_le_bytes(bytes.get(1..5).ok_or_else(corrupt)?.try_into().unwrap())
                as usize;
            let (prefix, matrix) = if bytes[0] == BANDED_VERSION {
                let n = u32::from_le_bytes(bytes.get(5..9).ok_or_else(corrupt)?.try_into().unwrap())
                    as usize;
                if n == 0 || n >= first || n % 32 != 0 {
                    return Err(corrupt());
                }
                (n, &bytes[9..])
            } else {
                (first, &bytes[5..])
            };
            let p = Projection::deserialize(matrix)?;
            if first == 0 || first > p.rank() || first % 16 != 0 {
                return Err(corrupt());
            }
            Ok(Self::Projected(
                p,
                Bands {
                    prefix,
                    head: first,
                },
            ))
        } else if bytes.first() == Some(&4) {
            let p = Projection::deserialize(&bytes[1..])?;
            let first = (p.rank() + 1) / 2;
            Ok(Self::Projected(
                p,
                Bands {
                    prefix: first,
                    head: first,
                },
            ))
        } else {
            ScanCodec::deserialize(bytes).map(Self::Affine)
        }
    }
    pub(super) fn metric(&self) -> Metric {
        match self {
            Self::Affine(c) => c.metric(),
            Self::Projected(_, _) => Metric::Cosine,
        }
    }
    pub(super) fn encode(&self, row: &[f32], out: &mut [u8]) -> bool {
        match self {
            Self::Affine(c) => c.encode(row, out),
            Self::Projected(p, bands) => {
                out.len() == self.record_len()
                    && p.lift_batch(&[row]).pop().flatten().is_some_and(|mut v| {
                        encode_lifted(&mut v, *bands, out);
                        true
                    })
            }
        }
    }
    pub(super) fn build_scratch(&self, rows: usize, threads: usize) -> usize {
        match self {
            Self::Projected(p, _) => rows
                .min(TILE.saturating_mul(threads.max(1)))
                .saturating_mul((p.dimension() + p.rank() + 1) * 16 + 128),
            _ => 0,
        }
    }
    pub(super) fn batch_codes(
        &self,
        values: &[&crate::vector::VectorValue],
    ) -> Option<Vec<Option<Box<[u8]>>>> {
        let Self::Projected(p, bands) = self else {
            return None;
        };
        let mut out = Vec::with_capacity(values.len());
        for tile in values.chunks(TILE) {
            let decoded: Vec<_> = tile.iter().map(|v| super::codec::to_f32(*v)).collect();
            out.extend(self.project_codes(p, *bands, &decoded));
        }
        Some(out)
    }
    pub(super) fn batch_dense_codes(&self, rows: &[Vec<f32>]) -> Vec<Option<Box<[u8]>>> {
        match self {
            Self::Projected(p, bands) => self.project_codes(p, *bands, rows),
            Self::Affine(_) => rows
                .iter()
                .map(|row| {
                    let mut record = vec![0; self.record_len()].into_boxed_slice();
                    self.encode(row, &mut record).then_some(record)
                })
                .collect(),
        }
    }
    fn project_codes(
        &self,
        p: &Projection,
        bands: Bands,
        rows: &[Vec<f32>],
    ) -> Vec<Option<Box<[u8]>>> {
        p.lift_batch(rows)
            .into_iter()
            .map(|v| {
                v.map(|mut v| {
                    let mut record = vec![0; self.record_len()].into_boxed_slice();
                    encode_lifted(&mut v, bands, &mut record);
                    record
                })
            })
            .collect()
    }
    pub(super) fn prepare(&self, query: &[f32]) -> Option<IvfQuery> {
        match self {
            Self::Affine(c) => ScanQuery::new(c, query).map(IvfQuery::Affine),
            Self::Projected(p, bands) => {
                use crate::engine::executor::mem_budget::{
                    ControlledMemoryCategory, ControlledMemoryCharge,
                };
                // The query's existing dimension charge covers the packed codes.
                // Reserve the temporary normalized row and projection buffers;
                // under memory pressure the caller can still scan exact payloads.
                let _scratch = ControlledMemoryCharge::try_new(
                    ControlledMemoryCategory::StorageScratch,
                    self.build_scratch(1, 1),
                )
                .ok()?;
                Some(IvfQuery::Projected(ProjectedQuery::new(
                    p.lift_batch(&[query]).pop().flatten()?,
                    p.dimension(),
                    *bands,
                )))
            }
        }
    }
}

fn norm(v: &[f32]) -> f64 {
    v.iter().map(|&a| f64::from(a).powi(2)).sum::<f64>().sqrt()
}
fn quantize(block: &[f32], codes: &mut [u8]) -> (f32, f32) {
    let scale = block.iter().map(|v| v.abs()).fold(0.0, f32::max) / 127.;
    let inv = if scale > 0. {
        f64::from(scale).recip()
    } else {
        0.
    };
    let mut squared = 0.;
    for (&v, c) in block.iter().zip(codes) {
        let value = (f64::from(v) * inv).round().clamp(-127., 127.) as i8;
        *c = value as u8;
        squared += (f64::from(v) - f64::from(scale) * f64::from(value)).powi(2);
    }
    (
        scale,
        f32_at_least(squared.sqrt() * (1. + 4. * block.len() as f64 * f64::EPSILON)),
    )
}
fn encode_lifted(lifted: &mut [f32], bands: Bands, out: &mut [u8]) {
    let split = bands.head;
    let first = std::mem::take(&mut lifted[0]);
    let tail1 = f32_at_least(norm(&lifted[split..]));
    let tail2 = std::mem::take(lifted.last_mut().unwrap());
    if bands.split() {
        // The middle bytes share the head scale. Only the final stage needs
        // the tail scale, error and length, so keep them behind those bytes.
        let (prefix, rest) = out.split_at_mut(PREFIX_HEADER);
        let (head, rest) = rest.split_at_mut(split);
        let (suffix, tail) = rest.split_at_mut(TAIL_HEADER);
        let (hs, he) = quantize(&lifted[..split], head);
        let m = signed(&head[bands.prefix..]);
        let middle_norm = f32_at_least(f64::from(dot_i8(m, m)).sqrt() * f64::from(hs));
        let (ts, te) = quantize(&lifted[split..], tail);
        for (dst, v) in prefix
            .chunks_exact_mut(4)
            .zip([first, hs, he, tail1, middle_norm])
        {
            dst.copy_from_slice(&v.to_le_bytes());
        }
        for (dst, v) in suffix.chunks_exact_mut(4).zip([ts, te, tail2]) {
            dst.copy_from_slice(&v.to_le_bytes());
        }
        return;
    }
    let (head, codes) = out.split_at_mut(HEADER);
    let (scale1, err1) = quantize(&lifted[..split], &mut codes[..split]);
    let (scale2, err2) = quantize(&lifted[split..], &mut codes[split..]);
    for (dst, v) in head
        .chunks_exact_mut(4)
        .zip([first, scale1, err1, tail1, scale2, err2, tail2])
    {
        dst.copy_from_slice(&v.to_le_bytes());
    }
}
fn signed(b: &[u8]) -> &[i8] {
    // SAFETY: i8 and u8 have identical alignment and every byte is valid.
    unsafe { std::slice::from_raw_parts(b.as_ptr().cast(), b.len()) }
}
#[inline]
fn field<const N: usize>(row: &[u8; N], n: usize) -> f64 {
    f64::from(f32::from_le_bytes(
        row[n * 4..n * 4 + 4].try_into().unwrap(),
    ))
}

// The unit lifted row consists of the exact leading coordinate, the
// quantized prefix and the tail. For its prefix length u, (u-0.5)^2 >= 0
// gives u <= u^2+0.25. Allow for f32 rounding of the stored norms.
#[inline]
fn prefix_norm_bound(first: f64, tail: f64) -> f64 {
    (1.25 - first * first - tail * tail).min(1.0) + 16.0 * f64::from(f32::EPSILON)
}

struct QueryBlock {
    codes: Vec<u8>,
    scale: f64,
    error: f64,
    norm: f64,
    tail: f64,
}
impl QueryBlock {
    fn new(v: &[f32], tail: f64) -> Self {
        let mut codes = vec![0; v.len()];
        let (scale, err) = quantize(v, &mut codes);
        // Quantized-query norm bounds its product with row quantization error.
        Self {
            codes,
            scale: f64::from(scale),
            error: f64::from(err) * 1.00001,
            norm: norm(v) + f64::from(err),
            tail,
        }
    }
    #[inline]
    fn contribution(
        &self,
        row: &[u8; HEADER],
        header: usize,
        dot: i32,
        row_norm: f64,
    ) -> (f64, f64) {
        let value = f64::from(dot) * self.scale * field(row, header);
        let error = self.error * row_norm + self.norm * field(row, header + 1);
        (value, error)
    }
}

pub(super) struct ProjectedQuery {
    prefix: usize,
    middle_norm: f64,
    first: f64,
    blocks: [QueryBlock; 2],
    slack: f64,
}
impl ProjectedQuery {
    fn new(mut lifted: Vec<f32>, source_dim: usize, bands: Bands) -> Self {
        let split = bands.head;
        let first = f64::from(std::mem::take(&mut lifted[0]));
        let tail1 = norm(&lifted[split..]);
        let tail2 = f64::from(std::mem::take(lifted.last_mut().unwrap()));
        let blocks = [
            QueryBlock::new(&lifted[..split], tail1),
            QueryBlock::new(&lifted[split..], tail2),
        ];
        // Covers f32 coordinate conversion, f64 projection and the original
        // scorer's f32 dot/norm reductions in the source dimension.
        let slack = 1e-5 + 2. * (source_dim + 32) as f64 * f64::from(f32::EPSILON);
        let m = signed(&blocks[0].codes[bands.prefix..]);
        let middle_norm = f64::from(dot_i8(m, m)).sqrt() * blocks[0].scale;
        Self {
            prefix: bands.prefix,
            middle_norm,
            first,
            blocks,
            slack,
        }
    }

    fn banded_bounds4(&self, rows: &[(&[u8], &[u8]); 4], threshold: f64) -> [(f64, f64); 4] {
        let mut out = [(0., 0.); 4];
        self.visit_bands::<true>(rows, threshold, |i, lo, hi| out[i] = (lo, hi));
        out
    }

    // Each unit block has reconstructed norm at most 1 + sqrt(1024)/254.
    // Byte dot products in at most 1024 dimensions convert exactly to f32.
    // The scaled terms are below 2 in magnitude. 128 epsilons cover the
    // f32 conversions, products, additions and endpoint rounding across
    // all three bands in addition to the original-space scoring allowance.
    #[inline(always)]
    fn visit_bands<const ALL: bool>(
        &self,
        rows: &[(&[u8], &[u8]); 4],
        threshold: f64,
        mut visit: impl FnMut(usize, f64, f64),
    ) {
        let [head, tail] = &self.blocks;
        let (prefix_query, middle_query) = signed(&head.codes).split_at(self.prefix);
        let prefix = |i: usize| signed(&rows[i].0[PREFIX_HEADER..]);
        let dots = dot_i8_batch4_ptrs(prefix_query, [prefix(0), prefix(1), prefix(2), prefix(3)]);
        // Finish the first bound for all lanes before following any suffix.
        // Keeping this loop branch-free lets the compiler vectorize the
        // interval arithmetic independently of refinement.
        let roundoff = self.slack as f32 + 128. * f32::EPSILON;
        let mut errors = [0.; 4];
        let mut scales = [0.; 4];
        let mut distances = [0.; 4];
        let mut tails = [0.; 4];
        let mut spans = [0.; 4];
        let mut rest_spans = [0.; 4];
        for i in 0..4 {
            let h: &[u8; PREFIX_HEADER] = rows[i].0[..PREFIX_HEADER].try_into().unwrap();
            let alpha = field(h, 0) as f32;
            scales[i] = (head.scale as f32) * (field(h, 1) as f32);
            tails[i] = field(h, 3) as f32;
            errors[i] = roundoff
                + (head.error as f32)
                    * ((1.25 - alpha * alpha - tails[i] * tails[i]).min(1.) + 16. * f32::EPSILON)
                + (head.norm as f32) * (field(h, 2) as f32);
            distances[i] = 1. - (self.first as f32) * alpha - scales[i] * (dots[i] as f32);
            rest_spans[i] = errors[i] + (head.tail as f32) * tails[i];
            spans[i] = rest_spans[i] + (self.middle_norm as f32) * (field(h, 4) as f32);
        }
        for i in 0..4 {
            let mut d = distances[i];
            let mut span = spans[i];
            if f64::from(d - span) <= threshold {
                let suffix = rows[i].1;
                let scale = scales[i];
                let tail_span = rest_spans[i];
                let error = errors[i];
                let row_tail = tails[i];
                let (middle, rest) = suffix.split_at(middle_query.len());
                d -= scale * (dot_i8(middle_query, signed(middle)) as f32);
                span = tail_span;
                if f64::from(d - span) <= threshold {
                    let (fields, codes) = rest.split_at(TAIL_HEADER);
                    let t: &[u8; TAIL_HEADER] = fields.try_into().unwrap();
                    d -= (tail.scale as f32)
                        * (field(t, 0) as f32)
                        * (dot_i8(signed(&tail.codes), signed(codes)) as f32);
                    span = error
                        + (tail.error as f32) * row_tail
                        + (tail.norm as f32) * (field(t, 1) as f32)
                        + (tail.tail as f32) * (field(t, 2) as f32);
                }
            }
            let low = f64::from(d - span);
            if ALL || low <= threshold {
                visit(i, low, f64::from(d + span));
            }
        }
    }

    fn bounds4(&self, rows: &[(&[u8], &[u8]); 4], threshold: f64) -> [(f64, f64); 4] {
        let [a, b] = &self.blocks;
        if self.prefix < a.codes.len() {
            return self.banded_bounds4(rows, threshold);
        }
        let split = HEADER + a.codes.len();
        let prefix = |i: usize| signed(&rows[i].0[HEADER..split]);
        let dots = dot_i8_batch4_ptrs(
            signed(&a.codes),
            [prefix(0), prefix(1), prefix(2), prefix(3)],
        );
        let mut bounds = [(0., 0.); 4];
        for (i, dst) in bounds.iter_mut().enumerate() {
            let (row, suffix) = rows[i];
            let header: &[u8; HEADER] = row[..HEADER].try_into().unwrap();
            let row_tail = field(header, 3);
            let row_head = prefix_norm_bound(field(header, 0), row_tail);
            let (dot, err) = a.contribution(header, 1, dots[i], row_head);
            let d = 1. - self.first * field(header, 0) - dot;
            let error = err + self.slack;
            // The omitted inner product is bounded by the two tail norms.
            let span = error + a.tail * row_tail;
            *dst = if d - span > threshold {
                (d - span, d + span)
            } else {
                let dot = dot_i8(signed(&b.codes), signed(suffix));
                let (dot, err) = b.contribution(header, 4, dot, row_tail);
                let d = d - dot;
                let span = error + err + b.tail * field(header, 6);
                (d - span, d + span)
            };
        }
        bounds
    }
}
impl IvfQuery {
    pub(super) fn widen(&mut self, error: f64) -> bool {
        match self {
            Self::Projected(q) => {
                // Compressed rows are normalized in f64 before narrowing and
                // lifting. Their conversion error is bounded in vector norm,
                // without the dimension-scaled raw f32 dot reduction error.
                // Include the compressed scorer's own error separately.
                q.slack = 1e-5 + 8. * f64::from(f32::EPSILON) + error;
                true
            }
            _ => false,
        }
    }
    pub(super) fn visit_run<'a>(
        &self,
        len: usize,
        record: impl Fn(usize) -> (&'a [u8], &'a [u8]),
        mut threshold: f64,
        mut visit: impl FnMut(usize, f64, f64) -> f64,
    ) {
        if let Self::Projected(q) = self {
            if q.prefix < q.blocks[0].codes.len() {
                for pos in (0..len).step_by(4) {
                    let live = (len - pos).min(4);
                    let rows = if live == 4 {
                        std::array::from_fn(|j| record(pos + j))
                    } else {
                        std::array::from_fn(|j| record(pos + j.min(live - 1)))
                    };
                    q.visit_bands::<false>(&rows, threshold, |j, low, high| {
                        if j < live {
                            threshold = visit(pos + j, low, high);
                        }
                    });
                }
                return;
            }
        }
        // Consecutive affine postings share a page and query weights. Score
        // complete groups without padding; the four-row loop handles the tail.
        let mut start = 0;
        if let Self::Affine(q) = self {
            while len - start >= 8 {
                let rows: [_; 8] = std::array::from_fn(|j| record(start + j).0);
                for (j, (low, high)) in q.bounds_batch(rows).into_iter().enumerate() {
                    threshold = visit(start + j, low, high);
                }
                start += 8;
            }
        }
        for pos in (start..len).step_by(4) {
            let live = (len - pos).min(4);
            let rows = std::array::from_fn(|j| record(pos + j.min(live - 1)));
            let bounds = self.bounds4(&rows, threshold);
            for (j, (lo, hi)) in bounds.into_iter().take(live).enumerate() {
                threshold = visit(pos + j, lo, hi);
            }
        }
    }

    #[inline]
    pub(super) fn bounds4(&self, rows: &[(&[u8], &[u8]); 4], threshold: f64) -> [(f64, f64); 4] {
        match self {
            Self::Affine(q) => q.bounds_batch(rows.map(|r| r.0)),
            Self::Projected(q) => q.bounds4(rows, threshold),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::vector::distance::PreparedF32Distance;
    #[test]
    fn projected_run_preserves_cutoff_ties_and_partial_groups() {
        let mut seed = 9918731u64;
        for (width, prefix, head) in [(128, 32, 64), (352, 160, 224), (1024, 384, 768)] {
            let bands = Bands { prefix, head };
            let rows: Vec<Vec<f32>> = (0..19)
                .map(|i| {
                    let mut v = vec![0.; width];
                    if i < 3 {
                        v[if i == 2 { width - 1 } else { 0 }] = 1.;
                    } else {
                        for x in &mut v {
                            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                            *x = ((seed >> 32) as i32) as f32;
                        }
                        let n = norm(&v);
                        for x in &mut v {
                            *x = (f64::from(*x) / n) as f32;
                        }
                        v[width - 1] = v[width - 1].abs();
                    }
                    v
                })
                .collect();
            let records: Vec<_> = rows
                .iter()
                .map(|x| {
                    let mut bytes = vec![0; PREFIX_HEADER + TAIL_HEADER + width];
                    encode_lifted(&mut x.clone(), bands, &mut bytes);
                    bytes
                })
                .collect();
            for q in &rows {
                let scan = IvfQuery::Projected(ProjectedQuery::new(q.clone(), 1024, bands));
                let exact: Vec<_> = rows
                    .iter()
                    .map(|x| {
                        let d = 1.
                            - q[..width - 1]
                                .iter()
                                .zip(x)
                                .map(|(&a, &b)| f64::from(a) * f64::from(b))
                                .sum::<f64>();
                        let discarded = f64::from(q[width - 1]) * f64::from(x[width - 1]);
                        (d - discarded, d + discarded)
                    })
                    .collect();
                for len in [1, 3, 4, 5, 15, 16, 17, 19] {
                    for threshold in [f64::INFINITY, exact[len - 1].0, 0.] {
                        let mut seen = vec![false; len];
                        scan.visit_run(
                            len,
                            |i| records[i].split_at(PREFIX_HEADER + prefix),
                            threshold,
                            |i, lo, hi| {
                                assert!(!seen[i]);
                                seen[i] = true;
                                assert!(lo <= exact[i].0 && hi >= exact[i].1);
                                threshold
                            },
                        );
                        for (i, found) in seen.into_iter().enumerate() {
                            assert!(found || exact[i].0 > threshold);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn projected_bounds_cover_opposite_unobserved_components_and_reopen() {
        let dim = 256usize;
        let rank = 127usize;
        let mut definition = Vec::new();
        definition.extend_from_slice(&(dim as u32).to_le_bytes());
        definition.extend_from_slice(&(rank as u32).to_le_bytes());
        for i in 0..rank {
            for j in 0..dim {
                definition.extend_from_slice(&(if i == j { 1f32 } else { 0. }).to_le_bytes());
            }
        }

        let mut rows = vec![vec![0.; dim]; 8];
        for (i, x) in rows.iter_mut().enumerate() {
            x[i / 2] = (i / 2) as f32;
            x[dim - 1] = if i % 2 == 0 { 1. } else { -1. };
        }
        let mut seed = 718537u64;
        rows.extend((0..16).map(|_| {
            (0..dim)
                .map(|_| {
                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                    ((seed >> 32) as i32 as f64 / i32::MAX as f64) as f32
                })
                .collect::<Vec<_>>()
        }));
        for prefix in [32, 64] {
            let projection = Projection::deserialize(&definition).unwrap();
            let book = IvfCodec::Projected(projection, Bands { prefix, head: 64 });
            let book = IvfCodec::deserialize(&book.serialize()).unwrap();
            for q in &rows {
                let exact = PreparedF32Distance::new(q, Metric::Cosine);
                let scan = book.prepare(q).unwrap();
                for xs in rows.chunks_exact(4) {
                    let rs: Vec<_> = xs
                        .iter()
                        .map(|x| {
                            let mut record = vec![0; book.record_len()];
                            assert!(book.encode(x, &mut record));
                            record
                        })
                        .collect();
                    for t in [f64::NEG_INFINITY, 0.5, f64::INFINITY] {
                        let bounds = scan.bounds4(
                            &std::array::from_fn(|j| rs[j].split_at(book.first_pass_len())),
                            t,
                        );
                        for (x, (lo, hi)) in xs.iter().zip(bounds) {
                            let bytes: Vec<_> = x.iter().flat_map(|v| v.to_le_bytes()).collect();
                            let score = exact.score_bytes(&bytes);
                            assert!(lo <= score && score <= hi, "{lo} <= {score} <= {hi}");
                        }
                    }
                }
            }
        }
        definition[8..12].copy_from_slice(&2f32.to_le_bytes());
        assert!(Projection::deserialize(&definition).is_err());
    }
}
