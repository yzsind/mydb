use crate::sieve_factor::SieveControl;
use rand::{RngCore, SeedableRng, rngs::StdRng};
use std::time::Instant;

use super::filter::MatrixRow;

const BLOCK: usize = u64::BITS as usize;
const CACHE_BYTES: usize = 128 * 1024 * 1024;

/// The transpose of the relation matrix, padded with zero rows or columns to
/// make a square black box. The padding adds no field operations.
struct Matrix {
    offsets: Vec<usize>,
    indices: Vec<u32>,
    dimension: usize,
}

impl Matrix {
    fn new(rows: &[MatrixRow], columns: usize) -> Self {
        let mut offsets = vec![0; columns + 1];
        for row in rows {
            for &column in &row.columns {
                offsets[column + 1] += 1;
            }
        }
        for i in 0..columns {
            offsets[i + 1] += offsets[i];
        }
        let mut ends = offsets[..columns].to_vec();
        let mut indices = vec![0; offsets[columns]];
        for (i, row) in rows.iter().enumerate() {
            for &column in &row.columns {
                indices[ends[column]] = u32::try_from(i).expect("relation index fits in u32");
                ends[column] += 1;
            }
        }
        Self {
            offsets,
            indices,
            dimension: rows.len().max(columns),
        }
    }

    fn multiply(
        &self,
        input: &[u64],
        output: &mut [u64],
        _workers: usize,
        control: &dyn SieveControl,
    ) -> Option<()> {
        let columns = self.offsets.len() - 1;
        for (i, (dst, ends)) in output[..columns]
            .iter_mut()
            .zip(self.offsets.windows(2))
            .enumerate()
        {
            if i.is_multiple_of(512) {
                control.checkpoint()?;
            }
            *dst = self.indices[ends[0]..ends[1]]
                .iter()
                .fold(0, |sum, &index| sum ^ input[index as usize]);
        }
        output[columns..].fill(0);
        Some(())
    }
}

pub(crate) struct Kernel {
    words: Vec<u64>,
    candidates: u64,
}

impl Kernel {
    pub(crate) fn dependencies(&self) -> impl Iterator<Item = impl Iterator<Item = usize> + '_> {
        bits(self.candidates).map(|lane| {
            self.words
                .iter()
                .enumerate()
                .filter_map(move |(i, &word)| (word & (1 << lane) != 0).then_some(i))
        })
    }
}

fn bits(mut value: u64) -> impl Iterator<Item = usize> {
    std::iter::from_fn(move || {
        if value == 0 {
            return None;
        }
        let index = value.trailing_zeros() as usize;
        value &= value - 1;
        Some(index)
    })
}

/// One column of a right approximant to [S(t) | I]. 'polynomial' contains its
/// top block F; its bottom block is implicit in the residual series.
struct Approximation {
    degree: usize,
    polynomial: Vec<u64>,
    residual: Vec<u64>,
}

fn add_column(columns: &mut [Approximation], dst: usize, src: usize, from: usize) {
    let (a, b) = columns.split_at_mut(dst.max(src));
    let (dst, src) = if dst > src {
        (&mut b[0], &a[src])
    } else {
        (&mut a[dst], &b[0])
    };
    dst.polynomial
        .resize(dst.polynomial.len().max(src.polynomial.len()), 0);
    for (a, b) in dst.polynomial.iter_mut().zip(&src.polynomial) {
        *a ^= b;
    }
    for (a, b) in dst.residual[from..].iter_mut().zip(&src.residual[from..]) {
        *a ^= b;
    }
}

/// Iterative matrix Padé approximation (the block Berlekamp–Massey step).
/// Shift the bottom block by one so generator columns of degree d satisfy
/// S(t) F(t) = G(t) mod t^L with deg(G) < d.
fn generator(
    sequence: &[Vec<u64>],
    width: usize,
    control: &dyn SieveControl,
) -> Option<Vec<Approximation>> {
    let len = sequence.len();
    let mut columns: Vec<_> = (0..2 * width)
        .map(|i| {
            if i < width {
                Approximation {
                    degree: 0,
                    polynomial: vec![1 << i],
                    residual: sequence.iter().map(|block| block[i]).collect(),
                }
            } else {
                let mut residual = vec![0; len];
                residual[0] = 1 << (i - width);
                Approximation {
                    degree: 1,
                    polynomial: Vec::new(),
                    residual,
                }
            }
        })
        .collect();
    let mut order: Vec<_> = (0..columns.len()).collect();
    for k in 0..len {
        control.checkpoint()?;
        order.sort_unstable_by_key(|&i| (columns[i].degree, i));
        let mut pivots = [None; BLOCK];
        for &i in &order {
            while columns[i].residual[k] != 0 {
                let bit = columns[i].residual[k].trailing_zeros() as usize;
                if let Some(pivot) = pivots[bit] {
                    add_column(&mut columns, i, pivot, k);
                } else {
                    pivots[bit] = Some(i);
                    break;
                }
            }
        }
        for i in pivots.into_iter().flatten() {
            let column = &mut columns[i];
            column.degree += 1;
            if !column.polynomial.is_empty() {
                column.polynomial.push(0);
                let last = column.polynomial.len() - 1;
                column.polynomial.copy_within(..last, 1);
                column.polynomial[0] = 0;
            }
            column.residual.copy_within(k..len - 1, k + 1);
            column.residual[k] = 0;
        }
    }
    columns.sort_by_key(|column| column.degree);
    columns.retain(|column| {
        column.degree < len - 2 && column.polynomial.iter().any(|&word| word != 0)
    });
    Some(columns)
}

fn project(block: &[u64], projection: &[Vec<usize>], width: usize) -> Vec<u64> {
    let mut transpose = [0; BLOCK];
    for (i, indices) in projection.iter().enumerate() {
        transpose[i] = indices.iter().fold(0, |sum, &index| sum ^ block[index]);
    }
    let mut result = vec![0; width];
    for (left, &word) in transpose[..width].iter().enumerate() {
        for right in bits(word) {
            result[right] |= 1 << left;
        }
    }
    result
}

fn apply_coefficients(
    input: &[u64],
    output: &mut [u64],
    coefficients: &[u64; BLOCK],
    width: usize,
) {
    // Four Russians table for applying the small dense block coefficient.
    let mut tables = [[0u64; 256]; BLOCK / 8];
    for (group, coefficients) in tables
        .iter_mut()
        .zip(coefficients.chunks_exact(8))
        .take(width.div_ceil(8))
    {
        for index in 1usize..256 {
            group[index] =
                group[index & (index - 1)] ^ coefficients[index.trailing_zeros() as usize];
        }
    }
    let tables = &tables[..width.div_ceil(8)];
    for (&input, output) in input.iter().zip(output) {
        let bytes = input.to_le_bytes();
        for (tab, byte) in tables.iter().zip(bytes) {
            *output ^= tab[byte as usize];
        }
    }
}

fn reconstruct(
    matrix: &Matrix,
    columns: &[Approximation],
    width: usize,
    workers: usize,
    cache: &[u64],
    control: &dyn SieveControl,
) -> Option<Vec<u64>> {
    let dimension = matrix.dimension;
    let mut output = vec![0; dimension];
    let mut extension = Vec::new();
    let mut scratch = vec![0; dimension];
    let cached = cache.len() / dimension;
    let degree = columns
        .iter()
        .map(|column| column.degree)
        .max()
        .unwrap_or(0);
    for power in 0..=degree {
        control.checkpoint()?;
        // Reverse each generator F_j(t) individually. The projected sequence
        // starts at A*Z, so A*sum_i A^i Z [t^i] reverse(F_j) should be zero.
        let mut coefficient = [0; BLOCK];
        for (lane, column) in columns.iter().enumerate() {
            if let Some(&word) = column
                .degree
                .checked_sub(power)
                .and_then(|k| column.polynomial.get(k))
            {
                for source in bits(word) {
                    coefficient[source] |= 1 << lane;
                }
            }
        }
        let input = if power < cached {
            &cache[power * dimension..(power + 1) * dimension]
        } else {
            let previous = if power == cached {
                &cache[(cached - 1) * dimension..]
            } else {
                &extension
            };
            matrix.multiply(previous, &mut scratch, workers, control)?;
            if extension.is_empty() {
                extension = vec![0; dimension];
            }
            std::mem::swap(&mut scratch, &mut extension);
            &extension
        };
        if coefficient.iter().any(|&word| word != 0) {
            apply_coefficients(input, &mut output, &coefficient, width);
        }
    }
    Some(output)
}

/// Return one or more verified dependencies of a binary relation matrix.
pub(crate) fn kernel(
    rows: &[MatrixRow],
    columns: usize,
    workers: usize,
    seed: u64,
    stats: bool,
    control: &dyn SieveControl,
) -> Option<Kernel> {
    if rows.is_empty() {
        return None;
    }
    if columns == 0 {
        let words: Vec<_> = (0..rows.len())
            .map(|i| if i < BLOCK { 1 << i } else { 0 })
            .collect();
        let candidates = words.iter().fold(0, |all, &word| all | word);
        return Some(Kernel { words, candidates });
    }
    control.checkpoint()?;
    let dimension = rows.len().max(columns);
    let width = dimension.min(BLOCK);
    let len = 2 * dimension.div_ceil(width) + 16;
    let cached = (dimension.div_ceil(width) + 32).min((CACHE_BYTES / 8 / dimension).max(1));
    let nonzeros = rows.iter().map(|row| row.columns.len()).sum::<usize>();
    let workspace = dimension
        .saturating_mul(768)
        .saturating_add(cached.saturating_mul(dimension).saturating_mul(8))
        .saturating_add(len.saturating_mul(8192))
        .saturating_add(nonzeros.saturating_mul(16));
    control.memory(4, workspace)?;
    let matrix = Matrix::new(rows, columns);
    let dimension = matrix.dimension;
    let width = dimension.min(BLOCK);
    let mask = u64::MAX >> (BLOCK - width);
    let len = 2 * dimension.div_ceil(width) + 16;
    let cached = (dimension.div_ceil(width) + 32).min((CACHE_BYTES / 8 / dimension).max(1));
    let mut rng = StdRng::seed_from_u64(seed);
    for attempt in 0..3 {
        control.checkpoint()?;
        let start = Instant::now();
        let mut block = vec![0; dimension];
        for word in &mut block[..rows.len()] {
            *word = rng.next_u64() & mask;
        }
        let projection: Vec<Vec<usize>> = (0..width)
            .map(|_| {
                if attempt == 0 && columns > 256 {
                    // CADO's sparse left projection keeps Krylov sampling cheap.
                    let mut indices = std::collections::BTreeSet::new();
                    while indices.len() < 8 {
                        indices.insert((rng.next_u64() % columns as u64) as usize);
                    }
                    indices.into_iter().collect()
                } else {
                    (0..columns).filter(|_| rng.next_u32() & 1 != 0).collect()
                }
            })
            .collect();
        let mut scratch = vec![0; dimension];
        let mut cache = Vec::with_capacity(cached * dimension);
        let mut sequence = Vec::with_capacity(len);
        for power in 0..len {
            control.checkpoint()?;
            if power < cached {
                cache.extend_from_slice(&block);
            }
            matrix.multiply(&block, &mut scratch, workers, control)?;
            std::mem::swap(&mut block, &mut scratch);
            sequence.push(project(&block, &projection, width));
        }
        let krylov_s = start.elapsed().as_secs_f64();
        let start = Instant::now();
        let generator = generator(&sequence, width, control)?;
        let lingen_s = start.elapsed().as_secs_f64();
        let start = Instant::now();
        for chunk in generator.chunks(BLOCK) {
            let mut words = reconstruct(&matrix, chunk, width, workers, &cache, control)?;
            matrix.multiply(&words, &mut scratch, workers, control)?;
            words.truncate(rows.len());
            let nonzero = words.iter().fold(0, |all, &word| all | word);
            let invalid = scratch.iter().fold(0, |all, &word| all | word);
            let candidates = nonzero & !invalid;
            if stats {
                eprintln!(
                    "gnfs: block_wiedemann attempt={} block={} terms={} nonzeros={} krylov_s={krylov_s:.3} lingen_s={lingen_s:.3} reconstruction_s={:.3} null_vectors={}",
                    attempt + 1,
                    width,
                    len,
                    matrix.indices.len(),
                    start.elapsed().as_secs_f64(),
                    candidates.count_ones(),
                );
            }
            if candidates != 0 {
                return Some(Kernel { words, candidates });
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovers_and_checks_dependencies_of_a_rectangular_sparse_matrix() {
        let columns = 231;
        let mut rng = StdRng::seed_from_u64(52);
        let rows: Vec<_> = (0..columns + 25)
            .map(|i| {
                let support = (0..columns).filter(|_| rng.next_u32() % 13 == 0).collect();
                MatrixRow {
                    columns: support,
                    sources: vec![i],
                }
            })
            .collect();
        let result = kernel(
            &rows,
            columns,
            1,
            42,
            false,
            &crate::sieve_factor::NoControl,
        )
        .unwrap();
        let dependencies: Vec<_> = result
            .dependencies()
            .map(Iterator::collect::<Vec<_>>)
            .collect();
        assert!(dependencies.len() >= 8);
        for dependency in dependencies {
            assert!(!dependency.is_empty());
            let mut parity = vec![false; columns];
            for i in dependency {
                for &j in &rows[i].columns {
                    parity[j] ^= true;
                }
            }
            assert!(parity.iter().all(|&present| !present));
        }
    }

    #[test]
    fn recovers_the_kernel_of_a_singular_jordan_block() {
        let dimension = 129usize;
        let rows: Vec<_> = (0..dimension)
            .map(|i| MatrixRow {
                columns: i.checked_sub(1).into_iter().collect(),
                sources: vec![i],
            })
            .collect();
        let result = kernel(
            &rows,
            dimension,
            1,
            42,
            false,
            &crate::sieve_factor::NoControl,
        )
        .unwrap();
        for dependency in result.dependencies() {
            assert_eq!(dependency.collect::<Vec<_>>(), [0]);
        }
    }

    #[test]
    fn does_not_return_artificial_padding_as_a_dependency() {
        let rows: Vec<_> = (0..17)
            .map(|index| MatrixRow {
                columns: vec![index],
                sources: vec![],
            })
            .collect();
        assert!(kernel(&rows, 23, 1, 42, false, &crate::sieve_factor::NoControl).is_none());
    }
}
