use super::ntt::Convolution;
use crate::modular::Residues;
use crate::sieve_factor::SieveControl;
use num_bigint::BigUint;
use std::{cell::RefCell, ops::Range};

struct ProductTree<T> {
    // Reversed coefficients of the monic polynomial with these roots.
    reversed: Vec<T>,
    children: Option<Box<[Self; 2]>>,
}

struct Ring<'a, R: Residues, C: SieveControl + ?Sized> {
    control: &'a C,
    n: &'a BigUint,
    residues: &'a R,
    zero: R::Value,
    ntt: RefCell<Convolution>,
}

pub(super) struct Evaluator<'a, R: Residues, C: SieveControl + ?Sized> {
    ring: Ring<'a, R, C>,
    tree: ProductTree<R::Value>,
    reciprocal: Vec<R::Value>,
}

impl<'a, R: Residues, C: SieveControl + ?Sized> Evaluator<'a, R, C> {
    pub(super) fn new(
        n: &'a BigUint,
        residues: &'a R,
        roots: &[R::Value],
        control: &'a C,
    ) -> Option<Self> {
        control.checkpoint()?;
        let ring = Ring {
            control,
            n,
            residues,
            zero: residues.encode(BigUint::ZERO),
            ntt: RefCell::new(Convolution::default()),
        };
        let tree = ring.product_tree(roots)?;
        let reciprocal = ring.reciprocal(&tree.reversed)?;
        Some(Self {
            ring,
            tree,
            reciprocal,
        })
    }

    pub(super) fn degree(&self) -> usize {
        self.tree.reversed.len() - 1
    }

    /// Product of the values of the monic polynomial with the supplied roots,
    /// evaluated at the points in this evaluator's product tree.
    pub(super) fn cross_product(&self, roots: &[&R::Value]) -> Option<R::Value> {
        let degree = self.degree();
        let mut blocks = roots.chunks(degree);
        let mut reversed = self
            .ring
            .root_product(blocks.next().expect("giant block is nonempty"))?;
        for roots in blocks {
            // Accumulating blocks modulo the baby polynomial preserves the
            // values at its roots and shares one multipoint evaluation.
            reversed = self.reduce(reversed)?;
            let next = self.ring.root_product(roots)?;
            let len = reversed.len() + next.len() - 1;
            reversed = self.ring.multiply(&reversed, &next, 0..len)?;
        }
        if reversed.len() > degree + 1 {
            reversed = self.reduce(reversed)?;
        }
        let shift = degree + 1 - reversed.len();
        // For G = the giant polynomial and F = the baby polynomial, expand
        // G/F at infinity. Only the coefficients of x^-1 through x^-degree
        // are needed for the scaled remainder tree.
        let first = usize::from(shift == 0);
        let coefficients =
            self.ring
                .multiply(&reversed, &self.reciprocal, first..reversed.len())?;
        let mut scaled = vec![self.ring.zero(); shift.saturating_sub(1)];
        scaled.extend(coefficients);
        self.ring.evaluate_product(&self.tree, &scaled)
    }

    fn reduce(&self, mut polynomial: Vec<R::Value>) -> Option<Vec<R::Value>> {
        let degree = self.degree();
        if polynomial.len() <= degree {
            return Some(polynomial);
        }
        // Reverse the monic divisor and multiply by its reciprocal to get
        // the quotient. Compute only the coefficients needed for the remainder.
        let quotient_len = polynomial.len() - degree;
        let quotient = if quotient_len == 1 {
            vec![polynomial[0].clone()]
        } else {
            self.ring.multiply(
                &polynomial[..quotient_len],
                &self.reciprocal[..quotient_len],
                0..quotient_len,
            )?
        };
        let multiple = self.ring.multiply(
            &quotient,
            &self.tree.reversed,
            quotient_len..polynomial.len(),
        )?;
        let mut remainder = polynomial.split_off(quotient_len);
        for (coefficient, correction) in remainder.iter_mut().zip(&multiple) {
            *coefficient = self.ring.residues.sub(coefficient, correction);
        }
        Some(remainder)
    }
}

impl<R: Residues, C: SieveControl + ?Sized> Ring<'_, R, C> {
    fn zero(&self) -> R::Value {
        self.zero.clone()
    }

    fn root(&self, value: &R::Value) -> Vec<R::Value> {
        vec![self.residues.one(), self.residues.sub(&self.zero(), value)]
    }

    fn product_tree(&self, roots: &[R::Value]) -> Option<ProductTree<R::Value>> {
        if let [root] = roots {
            return Some(ProductTree {
                reversed: self.root(root),
                children: None,
            });
        }
        let (left, right) = roots.split_at(roots.len() / 2);
        let children = [self.product_tree(left)?, self.product_tree(right)?];
        let reversed = self.multiply(
            &children[0].reversed,
            &children[1].reversed,
            0..roots.len() + 1,
        )?;
        Some(ProductTree {
            reversed,
            children: Some(Box::new(children)),
        })
    }

    fn root_product(&self, roots: &[&R::Value]) -> Option<Vec<R::Value>> {
        if let [root] = roots {
            return Some(self.root(root));
        }
        let (left, right) = roots.split_at(roots.len() / 2);
        self.multiply(
            &self.root_product(left)?,
            &self.root_product(right)?,
            0..roots.len() + 1,
        )
    }

    fn reciprocal(&self, reversed: &[R::Value]) -> Option<Vec<R::Value>> {
        // The reversed monic polynomial has constant coefficient one, so
        // Newton iteration needs no modular inverses, even modulo a composite.
        let mut inverse = vec![self.residues.one()];
        while inverse.len() < reversed.len() {
            let known = inverse.len();
            let end = (2 * known).min(reversed.len());
            let error = self.multiply(&reversed[..end], &inverse, known..end)?;
            let correction = self.multiply(&inverse, &error, 0..end - known)?;
            let zero = self.zero();
            inverse.extend(
                correction
                    .iter()
                    .map(|value| self.residues.sub(&zero, value)),
            );
        }
        Some(inverse)
    }

    fn evaluate_product(
        &self,
        node: &ProductTree<R::Value>,
        scaled: &[R::Value],
    ) -> Option<R::Value> {
        let Some(children) = &node.children else {
            return Some(scaled[0].clone());
        };
        let left_degree = children[0].reversed.len() - 1;
        let right_degree = children[1].reversed.len() - 1;
        // Multiplying G/F by the sibling polynomial gives G divided by the
        // child's polynomial. Its polynomial part cannot contribute here.
        let left = self.multiply(scaled, &children[1].reversed, right_degree..scaled.len())?;
        let right = self.multiply(scaled, &children[0].reversed, left_degree..scaled.len())?;
        Some(self.residues.mul(
            &self.evaluate_product(&children[0], &left)?,
            &self.evaluate_product(&children[1], &right)?,
        ))
    }

    fn multiply(
        &self,
        a: &[R::Value],
        b: &[R::Value],
        range: Range<usize>,
    ) -> Option<Vec<R::Value>> {
        self.control.checkpoint()?;
        let terms = a.len().min(b.len());
        if terms <= 12 || terms * range.len() <= 256 {
            let mut output = Vec::with_capacity(range.len());
            for k in range {
                if k & 63 == 0 {
                    self.control.checkpoint()?;
                }
                let start = (k + 1).saturating_sub(b.len());
                let end = a.len().min(k + 1);
                output.push((start..end).fold(self.zero(), |sum, i| {
                    self.residues
                        .add(&sum, &self.residues.mul(&a[i], &b[k - i]))
                }));
            }
            return Some(output);
        }

        if terms >= 32
            && range.len() >= 32
            && let Some(output) = self.ntt.borrow_mut().multiply(
                self.residues,
                self.n,
                a,
                b,
                range.clone(),
                self.control,
            )
        {
            return Some(output);
        }

        self.control.checkpoint()?;
        // Pack coefficients with enough room for the sum of all products
        // contributing to a coefficient, so integer carries stay in each slot.
        let bits = self.n.bits() as usize;
        let payload = bits.div_ceil(8);
        let slot = (2 * bits + terms.next_power_of_two().ilog2() as usize).div_ceil(8);
        let pack = |polynomial: &[R::Value]| {
            let mut bytes = vec![0; slot * polynomial.len()];
            for (i, (coefficient, chunk)) in polynomial
                .iter()
                .zip(bytes.chunks_exact_mut(slot))
                .enumerate()
            {
                if i & 63 == 0 {
                    self.control.checkpoint()?;
                }
                self.residues.write_raw(coefficient, &mut chunk[..payload]);
            }
            Some(BigUint::from_bytes_le(&bytes))
        };
        let product = (pack(a)? * pack(b)?).to_bytes_le();
        let mut output = Vec::with_capacity(range.len());
        for k in range {
            if k & 63 == 0 {
                self.control.checkpoint()?;
            }
            let start = (k * slot).min(product.len());
            let end = ((k + 1) * slot).min(product.len());
            output.push(
                self.residues
                    .reduce_raw_product(&product[start..end], self.n),
            );
        }
        Some(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modular::{BigResidues, Montgomery};
    use crypto_bigint::nlimbs;

    fn agrees_with_direct_product<R: Residues>(n: &BigUint, residues: &R) {
        let encode = |i: u32| residues.encode((n - 1u32) * i / 256u32);
        let mut babies: Vec<_> = (0..65).map(|i| encode(255 - i * 3)).collect();
        babies[42] = babies[7].clone();
        let mut giants: Vec<_> = (0..137).map(|i| encode(2 + (i % 65) * 3)).collect();
        let tree = Evaluator::new(n, residues, &babies, &crate::sieve_factor::NoControl).unwrap();
        for len in [1, 9, 37, 64, 65, 66, 130, 137] {
            let mut direct = residues.one();
            for giant in &giants[..len] {
                for baby in &babies {
                    direct = residues.mul(&direct, &residues.sub(baby, giant));
                }
            }
            let points: Vec<_> = giants[..len].iter().collect();
            assert_eq!(
                residues.gcd_operand(&tree.cross_product(&points).unwrap()),
                residues.gcd_operand(&direct),
                "length {len}",
            );
        }
        giants[0] = babies[0].clone();
        assert_eq!(
            residues.gcd_operand(&tree.cross_product(&[&giants[0]]).unwrap()),
            BigUint::ZERO,
        );
    }

    #[test]
    fn scaled_tree_matches_direct_products_in_both_residue_representations() {
        let n = (BigUint::from(3u32) << 226u32) + 3u32;
        agrees_with_direct_product(&n, &Montgomery::<{ nlimbs(256) }>::new(&n));
        agrees_with_direct_product(&n, &BigResidues(&n));

        // At full width a packed coefficient can exceed two Montgomery words.
        let full_width = ((BigUint::from(1u32) << 254u32) - 1u32) * 3u32;
        agrees_with_direct_product(
            &full_width,
            &Montgomery::<{ nlimbs(256) }>::new(&full_width),
        );
    }

    #[test]
    fn arbitrary_width_product_tree_matches_direct_composite_ring_products() {
        for bits in [521usize, 4096] {
            let n = (BigUint::from(1u32) << bits) - 1u32;
            let residues = BigResidues(&n);
            let babies: Vec<_> = (1..=33u32).map(|i| &n - i).collect();
            let giants: Vec<_> = (35..=69u32).map(|i| &n - i).collect();
            let evaluator =
                Evaluator::new(&n, &residues, &babies, &crate::sieve_factor::NoControl).unwrap();
            let mut direct = residues.one();
            for g in &giants {
                for b in &babies {
                    direct = residues.mul(&direct, &residues.sub(b, g));
                }
            }
            assert_eq!(
                evaluator
                    .cross_product(&giants.iter().collect::<Vec<_>>())
                    .unwrap(),
                direct
            );
        }
    }
}
