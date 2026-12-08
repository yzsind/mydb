use super::SieveControl;
/// Incremental binary elimination, with the source rows recorded for each pivot.
pub(super) struct Dependencies {
    pivots: Vec<Option<(Vec<u64>, Vec<u64>)>>,
}

impl Dependencies {
    pub(super) fn new(columns: usize) -> Self {
        Self {
            pivots: vec![None; columns],
        }
    }

    pub(super) fn add(
        &mut self,
        mut row: Vec<u64>,
        index: usize,
        control: &dyn SieveControl,
    ) -> Option<Vec<u64>> {
        let mut combined = vec![0; index / 64 + 1];
        toggle(&mut combined, index);
        for word in (0..row.len()).rev() {
            while row[word] != 0 {
                control.checkpoint()?;
                let pivot = word * 64 + row[word].ilog2() as usize;
                if let Some((prior_row, prior_combined)) = &self.pivots[pivot] {
                    for (dst, src) in row.iter_mut().zip(prior_row) {
                        *dst ^= src;
                    }
                    for (dst, src) in combined.iter_mut().zip(prior_combined) {
                        *dst ^= src;
                    }
                } else {
                    row.truncate(word + 1);
                    self.pivots[pivot] = Some((row, combined));
                    return None;
                }
            }
        }
        Some(combined)
    }
}

pub(super) fn toggle(row: &mut [u64], index: usize) {
    row[index / 64] ^= 1 << (index % 64);
}

pub(super) fn set_bits(row: &[u64]) -> impl Iterator<Item = usize> {
    row.iter()
        .copied()
        .enumerate()
        .flat_map(|(word, mut mask)| {
            std::iter::from_fn(move || {
                if mask == 0 {
                    return None;
                }
                let index = 64 * word + mask.trailing_zeros() as usize;
                mask &= mask - 1;
                Some(index)
            })
        })
}
