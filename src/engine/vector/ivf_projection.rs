//! Contractive projection for exact cosine bounds. The discarded component
//! contributes at most the product of the row and query tail norms.
use super::distance::Metric;
use super::scan_codes::coded_space;
use crate::types::QueryError;

const MAX_DIM: usize = 1024;
#[cfg(target_os = "macos")]
const MAX_SAMPLE: usize = 3072;
pub(super) const TILE: usize = 16;

#[derive(Debug)]
pub(super) struct Projection {
    dim: usize,
    axes: Vec<f64>,
    shrink: f64,
}

#[cfg(target_os = "macos")]
#[link(name = "Accelerate", kind = "framework")]
unsafe extern "C" {
    fn cblas_dgemm(
        order: i32,
        trans_a: i32,
        trans_b: i32,
        m: i32,
        n: i32,
        k: i32,
        alpha: f64,
        a: *const f64,
        lda: i32,
        b: *const f64,
        ldb: i32,
        beta: f64,
        c: *mut f64,
        ldc: i32,
    );
    fn dsyev_(
        job: *const u8,
        uplo: *const u8,
        n: *const i32,
        matrix: *mut f64,
        lda: *const i32,
        eig: *mut f64,
        work: *mut f64,
        lwork: *const i32,
        info: *mut i32,
    ) -> i32;
}

impl Projection {
    pub(super) fn dimension(&self) -> usize {
        self.dim
    }
    pub(super) fn rank(&self) -> usize {
        self.axes.len() / self.dim
    }
    pub(super) fn allocated_bytes(&self) -> usize {
        self.axes.capacity() * 8
    }

    #[cfg(target_os = "macos")]
    pub(super) fn train<T: AsRef<[f32]>>(
        dim: usize,
        sample: impl Iterator<Item = T>,
    ) -> Option<(Self, usize)> {
        use crate::engine::executor::mem_budget::{
            ControlledMemoryCategory, ControlledMemoryCharge,
        };
        if !(256..=MAX_DIM).contains(&dim) || sample.size_hint().1.is_some_and(|n| n < dim * 2) {
            return None;
        }
        let _scratch = ControlledMemoryCharge::try_new(
            ControlledMemoryCategory::StorageScratch,
            (MAX_SAMPLE * dim + 3 * dim * dim + 64 * dim) * 8,
        )
        .ok()?;
        let mut rows = Vec::with_capacity(dim * MAX_SAMPLE);
        for row in sample.take(MAX_SAMPLE) {
            if row.as_ref().len() != dim {
                return None;
            }
            if let Some(y) = coded_space(row.as_ref(), Metric::Cosine) {
                rows.extend(y);
            }
        }
        let count = rows.len() / dim;
        if count < dim * 2 {
            return None;
        }
        let d = dim as i32;
        let mut cov = vec![0.; dim * dim];
        let mut eig = vec![0.; dim];
        let mut work = vec![0.; 64 * dim];
        let mut info = 0;
        // Row-major X^T X is symmetric and is also valid column-major LAPACK input.
        // All arrays and leading dimensions cover the supplied matrix sizes.
        unsafe {
            cblas_dgemm(
                101,
                112,
                111,
                d,
                d,
                count as i32,
                1.,
                rows.as_ptr(),
                d,
                rows.as_ptr(),
                d,
                0.,
                cov.as_mut_ptr(),
                d,
            );
            dsyev_(
                b"V".as_ptr(),
                b"U".as_ptr(),
                &d,
                cov.as_mut_ptr(),
                &d,
                eig.as_mut_ptr(),
                work.as_mut_ptr(),
                &(work.len() as i32),
                &mut info,
            );
        }
        if info != 0 || eig.iter().any(|v| !v.is_finite()) {
            return None;
        }
        let total = eig.iter().sum::<f64>();
        if total <= 0.0 {
            return None;
        }
        let mut retained = 0.0;
        let mut rank = 0usize;
        for &energy in eig.iter().rev() {
            rank += 1;
            retained += energy;
            if retained >= 0.991 * total {
                break;
            }
        }
        // Align the lifted vector (coordinates plus tail) for the packed codec.
        rank = (rank + 1).next_multiple_of(32).max(128) - 1;
        if rank + 1 > dim / 2 {
            return None;
        }
        let mut axes = Vec::with_capacity(dim * rank);
        for axis in cov.chunks_exact(dim).rev().take(rank) {
            axes.extend(axis.iter().map(|&v| f64::from(v as f32)));
        }
        let mut prefix_energy = 0.0;
        let prefix = eig
            .iter()
            .rev()
            .position(|v| {
                prefix_energy += v;
                prefix_energy >= 0.955 * total
            })
            .unwrap_or(rank - 1)
            + 1;
        let prefix = prefix.next_multiple_of(32).clamp(32, rank + 1 - 32);
        Some((Self::validated(dim, axes).ok()?, prefix))
    }

    fn validated(dim: usize, axes: Vec<f64>) -> Result<Self, QueryError> {
        let corrupt = super::persistence::corrupt;
        if !(256..=MAX_DIM).contains(&dim)
            || axes.len() % dim != 0
            || axes.iter().any(|v| !v.is_finite())
        {
            return Err(corrupt());
        }
        let r = axes.len() / dim;
        if r < 1 || r + 1 > dim / 2 || (r + 1) % 32 != 0 {
            return Err(corrupt());
        }
        let mut sums = vec![0.; r];
        // Gershgorin bounds the largest eigenvalue of A A^T regardless of
        // rounding of the saved basis, including when loading a foreign file.
        #[cfg(target_os = "macos")]
        let matrix = if r >= 64 {
            use crate::engine::executor::mem_budget::{
                ControlledMemoryCategory, ControlledMemoryCharge,
            };
            ControlledMemoryCharge::try_new(ControlledMemoryCategory::StorageScratch, r * r * 8)
                .ok()
        } else {
            None
        };
        #[cfg(target_os = "macos")]
        let summed = if let Some(_memory) = matrix {
            let mut gram = vec![0.; r * r];
            // SAFETY: all row-major dimensions/strides cover the allocated
            // basis and square Gram matrix. The shrink margin below covers
            // f64 reduction rounding as well as the saved f32 basis.
            unsafe {
                cblas_dgemm(
                    101,
                    111,
                    112,
                    r as i32,
                    r as i32,
                    dim as i32,
                    1.,
                    axes.as_ptr(),
                    dim as i32,
                    axes.as_ptr(),
                    dim as i32,
                    0.,
                    gram.as_mut_ptr(),
                    r as i32,
                );
            }
            for (sum, row) in sums.iter_mut().zip(gram.chunks_exact(r)) {
                *sum = row.iter().map(|x| x.abs()).sum();
            }
            true
        } else {
            false
        };
        #[cfg(not(target_os = "macos"))]
        let summed = false;
        if !summed {
            for i in 0..r {
                let a = &axes[i * dim..(i + 1) * dim];
                for j in 0..=i {
                    let b = &axes[j * dim..(j + 1) * dim];
                    let dot = a.iter().zip(b).map(|(x, y)| x * y).sum::<f64>().abs();
                    sums[i] += dot;
                    if j != i {
                        sums[j] += dot;
                    }
                }
            }
        }
        let bound = sums.into_iter().fold(0.0, f64::max);
        if !(0.99..=1.01).contains(&bound) {
            return Err(corrupt());
        }
        // Store the serialized basis unscaled. Reapply the same certified
        // shrink factor to projected coordinates after every matrix product.
        let shrink = 1.0 / (bound.max(1.0).sqrt() * 1.00001);
        Ok(Self { dim, axes, shrink })
    }

    pub(super) fn serialize(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + self.axes.len() * 4);
        out.extend_from_slice(&(self.dim as u32).to_le_bytes());
        out.extend_from_slice(&(self.rank() as u32).to_le_bytes());
        for &v in &self.axes {
            out.extend_from_slice(&(v as f32).to_le_bytes());
        }
        out
    }

    pub(super) fn deserialize(bytes: &[u8]) -> Result<Self, QueryError> {
        let corrupt = super::persistence::corrupt;
        if bytes.len() < 8 {
            return Err(corrupt());
        }
        let dim = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        let rank = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        if !(256..=MAX_DIM).contains(&dim) || rank >= dim || bytes.len() != 8 + dim * rank * 4 {
            return Err(corrupt());
        }
        let axes = bytes[8..]
            .chunks_exact(4)
            .map(|c| f64::from(f32::from_le_bytes(c.try_into().unwrap())))
            .collect();
        Self::validated(dim, axes)
    }

    // DGEMM uses row-major A and the transpose of the stored axes. A tile
    // shares the basis across the existing build worker's input rows.
    fn multiply(&self, rows: &[f64], out: &mut [f64]) {
        let rank = self.rank();
        let n = rows.len() / self.dim;
        assert_eq!(rows.len(), n * self.dim);
        assert_eq!(out.len(), n * rank);
        #[cfg(target_os = "macos")]
        unsafe {
            cblas_dgemm(
                101,
                111,
                112,
                n as i32,
                rank as i32,
                self.dim as i32,
                1.,
                rows.as_ptr(),
                self.dim as i32,
                self.axes.as_ptr(),
                self.dim as i32,
                0.,
                out.as_mut_ptr(),
                rank as i32,
            );
        }
        #[cfg(not(target_os = "macos"))]
        for (x, dst) in rows.chunks_exact(self.dim).zip(out.chunks_exact_mut(rank)) {
            for (v, axis) in dst.iter_mut().zip(self.axes.chunks_exact(self.dim)) {
                *v = x.iter().zip(axis).map(|(v, a)| v * a).sum();
            }
        }
    }

    pub(super) fn lift_batch<T: AsRef<[f32]>>(&self, rows: &[T]) -> Vec<Option<Vec<f32>>> {
        let rank = self.rank();
        let mut normalized = Vec::with_capacity(rows.len() * self.dim);
        let mut slots = Vec::with_capacity(rows.len());
        for (i, row) in rows.iter().enumerate() {
            if row.as_ref().len() != self.dim {
                continue;
            }
            if let Some(x) = coded_space(row.as_ref(), Metric::Cosine) {
                normalized.extend(x);
                slots.push(i);
            }
        }
        let mut result = vec![None; rows.len()];
        if slots.is_empty() {
            return result;
        }
        let mut projected = vec![0.; slots.len() * rank];
        self.multiply(&normalized, &mut projected);
        for (slot, p) in slots.into_iter().zip(projected.chunks_exact(rank)) {
            let mut lifted = Vec::with_capacity(rank + 1);
            let mut norm = 0.0;
            for &v in p {
                let y = v * self.shrink;
                norm += y * y;
                lifted.push(y as f32);
            }
            if norm > 1. || !norm.is_finite() {
                continue;
            }
            lifted.push((1. - norm).sqrt() as f32);
            result[slot] = Some(lifted);
        }
        result
    }
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;

    #[test]
    fn train_selects_concentrated_data_and_falls_back_for_full_rank() {
        let dim = 256;
        let mut rows = vec![vec![0.0; dim]; dim * 2];
        for (i, row) in rows.iter_mut().enumerate() {
            row[i % dim] = 1.0;
        }
        assert!(Projection::train(dim, rows.iter()).is_none());

        for row in &mut rows {
            row[0] += 8.0;
        }
        assert!(Projection::train(dim, rows.iter()).is_some());
        assert!(Projection::train(dim, rows[..dim].iter()).is_none());
    }
}
