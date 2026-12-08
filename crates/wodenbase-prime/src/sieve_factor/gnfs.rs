use super::SieveControl;
pub(crate) mod filter;
pub(crate) mod finite;
pub(crate) mod norm;
mod polynomial;
pub(crate) mod relations;
mod repair;
mod select;
mod sieve;
pub(crate) mod wiedemann;

use super::{distance, gf2, residue};
use finite::PrimeLookup;
use norm::{Cofactor, Norm, WordScore};
use num_bigint::{BigInt, BigUint};
use num_integer::Integer;
use num_traits::{One, Zero};
use polynomial::{Cubic, Element, Polynomial};
use relations::{LargeColumns, LargePrime, Partials, Relation, split_cofactor};
use sieve::{Lattice, LatticeWorkspace, Root, SieveArea, log_score, prime_weight, score_floor};
use std::collections::{BTreeMap, HashSet};
use std::time::Instant;

const MAX_RADIUS: u32 = 8192;
const CHARACTERS: usize = 24;
const QUARTIC_CHARACTERS: usize = 50;
const PRIME_POWER_LIMIT: i64 = 1 << 20;
const LOG_TOLERANCE: f32 = 4.0;
const LARGE_PRIME_MULTIPLIER: u32 = 16;
const DEFAULT_SPECIAL_QS: u32 = 4096;
const DEFAULT_MAX_BOUND: u32 = 30_000;
const C70_RATIONAL_BOUND: u32 = 343_245;
const C70_ALGEBRAIC_BOUND: u32 = 244_248;

#[derive(Clone, Copy)]
struct SieveProfile {
    rational_bound: u32,
    algebraic_bound: u32,
    rational_large: Option<u32>,
    algebraic_large: Option<u32>,
    radius: u32,
    q_min: Option<u32>,
}

impl SieveProfile {
    fn for_size(bits: u64) -> Self {
        if (200..=384).contains(&bits) {
            // The CADO-NFS c70 profile uses asymmetric smoothness and
            // cofactor limits. On the rational side mfb0=19 < lpb0=20.
            return Self {
                rational_bound: C70_RATIONAL_BOUND,
                algebraic_bound: C70_ALGEBRAIC_BOUND,
                rational_large: Some((1 << 19) - 1),
                algebraic_large: Some((1 << 21) - 1),
                radius: 1024,
                q_min: Some(18_640),
            };
        }
        let (bound, radius) = match bits {
            ..=48 => (500, 48),
            49..=64 => (1500, 96),
            65..=85 => (6000, 256),
            86..=104 => (12_000, 512),
            105..=112 => (20_000, 1024),
            113..=128 => (20_000, 2048),
            _ => (DEFAULT_MAX_BOUND, 2048),
        };
        Self {
            rational_bound: bound,
            algebraic_bound: bound,
            rational_large: None,
            algebraic_large: None,
            radius,
            q_min: None,
        }
    }

    fn bounds(self, options: &GnfsOptions) -> (u32, u32) {
        let algebraic = options.gnfs_bound.unwrap_or(self.algebraic_bound);
        let rational = options
            .gnfs_rational_bound
            .or(options.gnfs_bound)
            .unwrap_or(self.rational_bound);
        (rational, algebraic)
    }

    fn side_limits(self, options: &GnfsOptions) -> (SideLimits, SideLimits) {
        let (rational, algebraic) = self.bounds(options);
        let rational_large = options
            .gnfs_rational_large_prime_bound
            .or(options.gnfs_large_prime_bound);
        let rational_default = (options.gnfs_bound.is_none()
            && options.gnfs_rational_bound.is_none()
            && rational_large.is_none())
        .then_some(self.rational_large)
        .flatten();
        let algebraic_default = options
            .gnfs_bound
            .is_none()
            .then_some(self.algebraic_large)
            .flatten();
        (
            SideLimits {
                smooth: rational,
                large: rational_large
                    .or(rational_default)
                    .unwrap_or(rational * LARGE_PRIME_MULTIPLIER),
                cofactor_cap: rational_default.map(u64::from),
            },
            SideLimits {
                smooth: algebraic,
                large: options
                    .gnfs_large_prime_bound
                    .or(algebraic_default)
                    .unwrap_or(algebraic * LARGE_PRIME_MULTIPLIER),
                cofactor_cap: None,
            },
        )
    }
}

#[derive(Clone, Debug)]
pub struct GnfsOptions {
    /// Native GNFS smoothness bound (default depends on the input size).
    pub gnfs_bound: Option<u32>,
    /// Override the rational-side factor-base bound.
    pub gnfs_rational_bound: Option<u32>,
    /// Native GNFS lattice sieve radius (default depends on the input size).
    pub gnfs_radius: Option<u32>,
    /// Largest second lattice coordinate (defaults to the sieve radius).
    pub gnfs_height: Option<u32>,
    /// Resize the rectangle at fixed area to balance the skewed basis vectors.
    pub gnfs_adaptive_area: bool,
    /// Maximum special-q lattices per composite (0 disables native GNFS).
    pub gnfs_special_qs: u32,
    /// Maximum additional special-q lattices aimed at weak large-ideal columns.
    pub gnfs_repair_qs: u32,
    /// Smallest algebraic special-q prime (default depends on the polynomial).
    pub gnfs_q_min: Option<u32>,
    /// Number of independent special-q sieving workers.
    pub gnfs_threads: u8,
    /// Largest prime allowed in a GNFS cofactor (default depends on the input size).
    pub gnfs_large_prime_bound: Option<u32>,
    /// Override the rational-side large-prime bound.
    pub gnfs_rational_large_prime_bound: Option<u32>,
    /// Print GNFS sieving and filter statistics to stderr.
    pub gnfs_stats: bool,
}

impl Default for GnfsOptions {
    fn default() -> Self {
        Self {
            gnfs_bound: None,
            gnfs_rational_bound: None,
            gnfs_radius: None,
            gnfs_height: None,
            gnfs_adaptive_area: false,
            gnfs_special_qs: DEFAULT_SPECIAL_QS,
            gnfs_repair_qs: 0,
            gnfs_q_min: None,
            gnfs_threads: 1,
            gnfs_large_prime_bound: None,
            gnfs_rational_large_prime_bound: None,
            gnfs_stats: false,
        }
    }
}

impl GnfsOptions {
    pub(super) fn prime_limit(&self) -> u32 {
        if self.gnfs_special_qs == 0 {
            return 0;
        }
        self.gnfs_bound
            .unwrap_or(C70_RATIONAL_BOUND)
            .max(self.gnfs_rational_bound.unwrap_or(0))
            + 4096
    }
}

struct AlgebraicPrime {
    p: u32,
    roots: Vec<(u32, usize)>,
}

struct FactorBase<'a> {
    rational: &'a [u32],
    algebraic: Vec<AlgebraicPrime>,
    characters: Vec<Character>,
    character_start: usize,
    rational_start: usize,
    rational_limits: SideLimits,
    algebraic_limits: SideLimits,
    cofactor_primes: PrimeLookup,
}

struct Character {
    prime: i64,
    root: i64,
    squares: Vec<u64>,
}

impl Character {
    fn new(prime: u32, root: u32) -> Self {
        let p = prime as usize;
        let mut squares = vec![0; p.div_ceil(64)];
        let mut square = 0;
        // Consecutive squares differ by successive odd numbers. Work with
        // representatives up to p/2 and keep only the residue bitset.
        for x in 1..=p / 2 {
            square += 2 * x - 1;
            if square >= p {
                square -= p;
            }
            gf2::toggle(&mut squares, square);
        }
        Self {
            prime: i64::from(prime),
            root: i64::from(root),
            squares,
        }
    }

    fn negative(&self, a: i64, b: i64) -> Option<bool> {
        let value = (a - b * self.root).rem_euclid(self.prime) as usize;
        (value != 0).then(|| self.squares[value / 64] & (1 << (value % 64)) == 0)
    }
}

impl FactorBase<'_> {
    fn columns(&self) -> usize {
        self.character_start + self.characters.len()
    }
}

struct SideLimits {
    smooth: u32,
    large: u32,
    cofactor_cap: Option<u64>,
}

impl SideLimits {
    fn large_primes(
        &self,
        remainder: &Cofactor,
        two: bool,
        primes: &PrimeLookup,
    ) -> Option<[Option<u32>; 2]> {
        if remainder.is_one() {
            return Some([None; 2]);
        }
        let remainder = remainder.to_u64()?;
        if remainder > self.max_cofactor(two) {
            return None;
        }
        split_cofactor(remainder, self.smooth, self.large, two, primes)
    }

    fn score_gap(&self, two: bool) -> f32 {
        (self.max_cofactor(two) as f32).ln() + LOG_TOLERANCE
    }

    fn max_cofactor(&self, two: bool) -> u64 {
        let limit = u64::from(self.large).pow(if two { 2 } else { 1 });
        limit.min(self.cofactor_cap.unwrap_or(limit))
    }
}

pub(super) fn find_factor(
    n: &BigUint,
    primes: &[u32],
    options: &GnfsOptions,
    control: &dyn SieveControl,
) -> Option<BigUint> {
    control.checkpoint()?;

    if options.gnfs_special_qs == 0 {
        return None;
    }
    let profile = SieveProfile::for_size(n.bits());
    let (rational, algebraic) = profile.bounds(options);
    let trial = &primes[..primes.partition_point(|&p| p <= rational.max(algebraic))];
    if let Some(&factor) = trial.iter().find(|&&p| residue(n, p) == 0) {
        return Some(factor.into());
    }
    let start = options.gnfs_stats.then(Instant::now);
    let small_primes = &primes[..primes.partition_point(|&p| p <= 257)];
    let mut candidates =
        select::quartics(n, small_primes, usize::from(options.gnfs_threads), control);
    control.checkpoint()?;
    if !candidates.is_empty() {
        // Score the shortlist against the actual sieve. A polynomial with
        // a high Murphy E can still have poor yield in this lattice region.
        let pilot_lattices = if n.bits() >= 280 { 16 } else { 8 };
        if options.gnfs_special_qs < 256 {
            candidates.truncate(1);
        }
        let mut trial_count = 0;
        let mut best = None;
        for polynomial in candidates {
            control.checkpoint()?;
            if let Some(factor) = coefficient_factor(&polynomial, n) {
                return Some(factor);
            }
            let Some(prepared) = prepare_sieve(&polynomial, primes, profile, options, control)
            else {
                continue;
            };
            let mut yield_count = 0;
            if options.gnfs_special_qs >= 256 {
                let sieve = prepared.collector(&polynomial);
                let tasks: Vec<_> = prepared
                    .special_qs
                    .iter()
                    .step_by(if n.bits() >= 280 { 64 } else { 8 })
                    .take(pilot_lattices)
                    .map(|&(q, root)| SieveTask {
                        q,
                        root,
                        target: None,
                    })
                    .collect();
                trial_count += tasks.len();
                let seen = HashSet::new();
                let mut workspaces = sieve_workspaces(options);
                yield_count = tasks
                    .chunks(usize::from(options.gnfs_threads))
                    .flat_map(|tasks| sieve.batch(tasks, &seen, &mut workspaces, control))
                    .flatten()
                    .map(|(relation, _)| relation.points[0])
                    .collect::<HashSet<_>>()
                    .len();
                if options.gnfs_stats {
                    eprintln!(
                        "gnfs: pilot leading={} denominator={} skew={} lattices={} relations={yield_count}",
                        polynomial.leading,
                        polynomial.denominator,
                        polynomial.skew,
                        tasks.len()
                    );
                }
            }
            if best
                .as_ref()
                .is_none_or(|(score, _, _)| yield_count > *score)
            {
                best = Some((yield_count, polynomial, prepared));
            }
        }
        let (_, polynomial, mut prepared) = best?;
        prepared
            .special_qs
            .truncate(options.gnfs_special_qs as usize - trial_count);
        log_polynomial(&polynomial, start);
        return sieve_polynomial(n, &polynomial, prepared, options, control);
    }
    let polynomial = Cubic::select(n, small_primes)?;
    if let Some(factor) = coefficient_factor(&polynomial, n) {
        return Some(factor);
    }
    log_polynomial(&polynomial, start);
    let prepared = prepare_sieve(&polynomial, primes, profile, options, control)?;
    sieve_polynomial(n, &polynomial, prepared, options, control)
}

fn coefficient_factor<const D: usize>(polynomial: &Polynomial<D>, n: &BigUint) -> Option<BigUint> {
    let gcd = (BigUint::from(polynomial.denominator) * polynomial.leading).gcd(n);
    (!gcd.is_one() && gcd != *n).then_some(gcd)
}

fn log_polynomial<const D: usize>(polynomial: &Polynomial<D>, start: Option<Instant>) {
    if let Some(start) = start {
        eprintln!(
            "gnfs: polynomial_selection_s={:.3} degree={D} leading={} skew={} denominator={} m={} coefficients={:?}",
            start.elapsed().as_secs_f64(),
            polynomial.leading,
            polynomial.skew,
            polynomial.denominator,
            polynomial.m,
            polynomial.coefficients,
        );
    }
}

struct PreparedSieve<'a> {
    base: FactorBase<'a>,
    area: SieveArea,
    rational_roots: Vec<Root>,
    algebraic_roots: Vec<Root>,
    special_qs: Vec<(u32, u32)>,
    setup_seconds: Option<f64>,
}

impl PreparedSieve<'_> {
    fn collector<'a, const D: usize>(
        &'a self,
        polynomial: &'a Polynomial<D>,
    ) -> RelationSieve<'a, D> {
        RelationSieve {
            polynomial,
            base: &self.base,
            area: self.area,
            rational_roots: &self.rational_roots,
            algebraic_roots: &self.algebraic_roots,
            repair_reference: self.special_qs.last().map_or(1, |&(q, _)| q),
        }
    }
}

fn prepare_sieve<'a, const D: usize>(
    polynomial: &Polynomial<D>,
    primes: &'a [u32],
    profile: SieveProfile,
    options: &GnfsOptions,
    control: &dyn SieveControl,
) -> Option<PreparedSieve<'a>> {
    control.checkpoint()?;

    let setup_start = options.gnfs_stats.then(Instant::now);
    let (rational_limits, algebraic_limits) = profile.side_limits(options);
    let rational_bound = rational_limits.smooth;
    let bound = algebraic_limits.smooth;
    let radius = i64::from(options.gnfs_radius.unwrap_or(profile.radius));
    let rational = &primes[..primes.partition_point(|&p| p <= rational_bound)];
    let algebraic_primes = &primes[..primes.partition_point(|&p| p <= bound)];
    let character_primes = &primes[primes.partition_point(|&p| p <= rational_bound.max(bound))..];
    let rational_roots = rational_sieve_roots(polynomial, rational);
    let mut algebraic_roots = Vec::new();
    // The first two columns track signs, followed by rational primes and
    // algebraic ideals (p, alpha - r), then quadratic characters.
    let rational_start = if D == 3 { 2 } else { 3 };
    let mut column = rational_start + rational.len();
    let mut algebraic = Vec::new();
    for &p in algebraic_primes {
        control.checkpoint()?;
        let mut roots: Vec<_> = polynomial
            .roots(p)
            .into_iter()
            .filter_map(|root| {
                let derivative = polynomial.derivative_mod(i64::from(root), i64::from(p));
                if !add_algebraic_root(polynomial, p, root, derivative, &mut algebraic_roots) {
                    return None;
                }
                let index = column;
                column += 1;
                Some((root, index))
            })
            .collect();
        if polynomial.leading.is_multiple_of(p) {
            let derivative = polynomial.projective_derivative(p);
            if add_algebraic_root(polynomial, p, p, derivative, &mut algebraic_roots) {
                roots.push((p, column));
                column += 1;
            }
        }
        if !roots.is_empty() {
            algebraic.push(AlgebraicPrime { p, roots });
        }
    }
    let character_count = if D == 4 {
        QUARTIC_CHARACTERS
    } else {
        CHARACTERS
    };
    let characters: Vec<_> = character_primes
        .iter()
        .filter(|&&p| !polynomial.leading.is_multiple_of(p))
        .filter_map(|&p| {
            let root = polynomial
                .roots(p)
                .into_iter()
                .find(|&r| polynomial.derivative_mod(i64::from(r), i64::from(p)) != 0)?;
            Some(Character::new(p, root))
        })
        .take(character_count)
        .collect();
    if characters.len() < character_count {
        return None;
    }
    let cofactor_primes = PrimeLookup::new(rational_limits.large.max(algebraic_limits.large));
    let base = FactorBase {
        rational,
        algebraic,
        characters,
        character_start: column,
        rational_start,
        rational_limits,
        algebraic_limits,
        cofactor_primes,
    };

    let q_min = options
        .gnfs_q_min
        .or_else(|| {
            options
                .gnfs_bound
                .is_none()
                .then_some(profile.q_min)
                .flatten()
        })
        .unwrap_or(if D == 3 { 29 } else { bound / 4 });
    let special_qs: Vec<_> = base
        .algebraic
        .iter()
        .filter(|ideal| ideal.p >= q_min)
        .flat_map(|ideal| {
            ideal
                .roots
                .iter()
                .filter(move |&&(root, _)| root != ideal.p)
                .map(move |&(root, _)| (ideal.p, root))
        })
        .take(options.gnfs_special_qs as usize)
        .collect();
    Some(PreparedSieve {
        base,
        area: SieveArea {
            radius,
            height: options.gnfs_height.map_or(radius, i64::from),
            adapt: options.gnfs_adaptive_area
                || (profile.q_min.is_some()
                    && options.gnfs_radius.is_none()
                    && options.gnfs_height.is_none()),
        },
        rational_roots,
        algebraic_roots,
        special_qs,
        setup_seconds: setup_start.map(|start| start.elapsed().as_secs_f64()),
    })
}

fn sieve_polynomial<const D: usize>(
    n: &BigUint,
    polynomial: &Polynomial<D>,
    prepared: PreparedSieve<'_>,
    options: &GnfsOptions,
    control: &dyn SieveControl,
) -> Option<BigUint> {
    control.checkpoint()?;

    let sieve = prepared.collector(polynomial);
    let base = sieve.base;
    let special_qs = &prepared.special_qs;
    let mut relations = Vec::new();
    let mut partials = Partials::new();
    let mut large_columns = LargeColumns::new(base.columns());
    let mut seen = HashSet::new();
    let mut free_primes = HashSet::new();
    let mut free_count = 0;
    let mut next_solve = base.columns() + 32;
    let mut last_solved = 0;
    let mut dependencies_checked = HashSet::new();
    if let Some(seconds) = prepared.setup_seconds {
        eprintln!(
            "gnfs: factor_base_setup_s={seconds:.3} degree={D} factor_base_columns={} rational_bound={} algebraic_bound={} rational_large_bound={} algebraic_large_bound={} radius={} height={} special_qs={}",
            base.columns(),
            base.rational_limits.smooth,
            base.algebraic_limits.smooth,
            base.rational_limits.large,
            base.algebraic_limits.large,
            sieve.area.radius,
            sieve.area.height,
            special_qs.len()
        );
    }
    let mut workspaces = sieve_workspaces(options);
    let mut lattices = 0;
    let mut sieve_seconds = 0.0;
    for batch in special_qs.chunks(usize::from(options.gnfs_threads)) {
        control.checkpoint()?;
        control.memory(
            1,
            seen.len()
                .saturating_add(1)
                .saturating_mul(4096 + n.bits() as usize * 4),
        )?;
        let tasks: Vec<_> = batch
            .iter()
            .map(|&(q, root)| SieveTask {
                q,
                root,
                target: None,
            })
            .collect();
        let batch_start = options.gnfs_stats.then(Instant::now);
        let results = sieve.batch(&tasks, &seen, &mut workspaces, control);
        control.checkpoint()?;
        for (mut relation, large_primes) in results.into_iter().flatten() {
            control.memory(
                1,
                seen.len()
                    .saturating_add(1)
                    .saturating_mul(4096 + n.bits() as usize * 4),
            )?;
            if !seen.insert(relation.points[0]) {
                continue;
            }
            if D == 3 {
                let [left, right, _, _] = large_primes;
                if let Some(full) = partials.insert(relation, [left, right], 8 * base.columns()) {
                    relations.push(full);
                }
            } else {
                large_columns.assign(&mut relation, large_primes);
                relations.push(relation);
            }
        }
        control.memory(5, 0)?;
        lattices += batch.len();
        if let Some(start) = batch_start {
            sieve_seconds += start.elapsed().as_secs_f64();
        }
        if options.gnfs_stats && (lattices.is_multiple_of(256) || lattices == special_qs.len()) {
            eprintln!(
                "gnfs: lattices={lattices} raw={} rows={} columns={} sieving_s={sieve_seconds:.3}",
                seen.len(),
                relations.len(),
                large_columns.count()
            );
        }
        if relations.len() >= next_solve {
            if D == 4 {
                free_count += append_free_relations(
                    polynomial,
                    base,
                    &mut free_primes,
                    &mut large_columns,
                    &mut relations,
                );
                if options.gnfs_stats {
                    eprintln!("gnfs: free_relations={free_count}");
                }
            }
            if let Some(factor) = solve(
                n,
                polynomial,
                base,
                &relations,
                &mut dependencies_checked,
                SolveOptions {
                    columns: large_columns.count(),
                    require_excess: D != 3
                        && (lattices < special_qs.len() || options.gnfs_repair_qs != 0),
                    stats: options.gnfs_stats,
                    workers: usize::from(options.gnfs_threads),
                },
                control,
            ) {
                if options.gnfs_stats {
                    eprintln!("gnfs: completed lattices={lattices} sieving_s={sieve_seconds:.3}");
                }
                return Some(factor);
            }
            last_solved = relations.len();
            let increment = if D == 3 {
                128
            } else {
                (last_solved / 4).clamp(4096, 16_384)
            };
            next_solve = last_solved + increment;
        }
    }
    if relations.len() > last_solved {
        if D == 4 {
            free_count += append_free_relations(
                polynomial,
                base,
                &mut free_primes,
                &mut large_columns,
                &mut relations,
            );
            if options.gnfs_stats {
                eprintln!("gnfs: free_relations={free_count}");
            }
        }
        if let Some(factor) = solve(
            n,
            polynomial,
            base,
            &relations,
            &mut dependencies_checked,
            SolveOptions {
                columns: large_columns.count(),
                require_excess: D == 4 && options.gnfs_repair_qs != 0,
                stats: options.gnfs_stats,
                workers: usize::from(options.gnfs_threads),
            },
            control,
        ) {
            return Some(factor);
        }
    }
    if D == 4 && options.gnfs_repair_qs != 0 {
        return repair_relations(
            n,
            &sieve,
            special_qs,
            options,
            RepairPool {
                rows: &mut relations,
                large_columns: &mut large_columns,
                seen: &mut seen,
                free_primes: &mut free_primes,
                checked: &mut dependencies_checked,
            },
            control,
        );
    }
    None
}

struct RepairPool<'a> {
    rows: &'a mut Vec<Relation>,
    large_columns: &'a mut LargeColumns,
    seen: &'a mut HashSet<(i64, i64)>,
    free_primes: &'a mut HashSet<u32>,
    checked: &'a mut HashSet<Vec<usize>>,
}

fn repair_relations<const D: usize>(
    n: &BigUint,
    sieve: &RelationSieve<'_, D>,
    ordinary: &[(u32, u32)],
    options: &GnfsOptions,
    pool: RepairPool<'_>,
    control: &dyn SieveControl,
) -> Option<BigUint> {
    control.checkpoint()?;

    const ROUND: usize = 512;
    let mut coverage = filter::coverage(pool.rows, pool.large_columns.count(), control)?;
    let starting_singletons: Vec<_> = pool
        .large_columns
        .entries()
        .filter_map(|(_, col)| (coverage.degrees[col] == 1).then_some(col))
        .collect();
    if options.gnfs_stats {
        report_coverage(sieve.base, pool.large_columns, ordinary, &coverage);
    }
    let mut tried = HashSet::new();
    let mut lattices = 0;
    let start_rows = pool.rows.len();
    let mut repeated_rows = 0;
    let mut closed_targets = 0;
    let mut rational_qs = 0;
    let mut algebraic_qs = 0;
    let budget = options.gnfs_repair_qs as usize;
    let mut workspaces = sieve_workspaces(options);
    while lattices < budget {
        let ranked = repair::targets(
            pool.rows,
            &coverage,
            pool.large_columns,
            &tried,
            ROUND.min(budget - lattices),
        );
        if ranked.is_empty() {
            break;
        }
        let tasks: Vec<_> = ranked
            .into_iter()
            .filter_map(|target| {
                tried.insert(target);
                let q = target.prime();
                let root = match target {
                    LargePrime::Rational(_) => {
                        let p = i64::from(q);
                        let (lead, constant) = sieve.polynomial.rational_coefficients_mod(p);
                        let gcd = lead.extended_gcd(&p);
                        if gcd.gcd != 1 {
                            return None;
                        }
                        rational_qs += 1;
                        (-constant * gcd.x).rem_euclid(p) as u32
                    }
                    LargePrime::Algebraic { root, .. } => {
                        algebraic_qs += 1;
                        root
                    }
                };
                Some(SieveTask {
                    q,
                    root,
                    target: Some(target),
                })
            })
            .collect();
        for batch in tasks.chunks(usize::from(options.gnfs_threads)) {
            let results = sieve.batch(batch, pool.seen, &mut workspaces, control);
            for (task, relations) in batch.iter().zip(results) {
                let target_col = pool.large_columns.column(task.target.unwrap()).unwrap();
                let mut supplied = false;
                for (mut relation, ideals) in relations {
                    if !pool.seen.insert(relation.points[0]) {
                        continue;
                    }
                    let existing = ideals
                        .into_iter()
                        .flatten()
                        .filter(|&prime| pool.large_columns.column(prime).is_some())
                        .count();
                    repeated_rows += usize::from(existing > 1);
                    pool.large_columns.assign(&mut relation, ideals);
                    supplied |= relation.odd_columns.binary_search(&target_col).is_ok();
                    pool.rows.push(relation);
                }
                closed_targets += usize::from(supplied);
            }
        }
        lattices += tasks.len();
        append_free_relations(
            sieve.polynomial,
            sieve.base,
            pool.free_primes,
            pool.large_columns,
            pool.rows,
        );
        coverage = filter::coverage(pool.rows, pool.large_columns.count(), control)?;
        if options.gnfs_stats {
            let repaired = starting_singletons
                .iter()
                .filter(|&&col| coverage.degrees[col] >= 2)
                .count();
            eprintln!(
                "gnfs: repair lattices={lattices} rational_qs={rational_qs} algebraic_qs={algebraic_qs} targets_with_new_hit={closed_targets} added_rows={} rows_with_multiple_known_large_ideals={repeated_rows} initially_singleton_large_ideals_reused={repaired} core_rows={} core_columns={}",
                pool.rows.len() - start_rows,
                coverage.core_rows,
                coverage.core_columns
            );
        }
        if coverage.core_rows > coverage.core_columns
            && let Some(factor) = solve(
                n,
                sieve.polynomial,
                sieve.base,
                pool.rows,
                pool.checked,
                SolveOptions {
                    columns: pool.large_columns.count(),
                    require_excess: true,
                    stats: options.gnfs_stats,
                    workers: usize::from(options.gnfs_threads),
                },
                control,
            )
        {
            return Some(factor);
        }
    }
    if coverage.core_rows == 0 {
        return None;
    }
    solve(
        n,
        sieve.polynomial,
        sieve.base,
        pool.rows,
        pool.checked,
        SolveOptions {
            columns: pool.large_columns.count(),
            require_excess: false,
            stats: options.gnfs_stats,
            workers: usize::from(options.gnfs_threads),
        },
        control,
    )
}

fn report_coverage(
    base: &FactorBase,
    large_columns: &LargeColumns,
    ordinary: &[(u32, u32)],
    coverage: &filter::Coverage,
) {
    let ordinary: HashSet<_> = ordinary.iter().copied().collect();
    let mut kinds = vec![5; coverage.degrees.len()];
    kinds[base.rational_start..base.rational_start + base.rational.len()].fill(0);
    for ideal in &base.algebraic {
        for &(root, col) in &ideal.roots {
            kinds[col] = if ordinary.contains(&(ideal.p, root)) {
                2
            } else {
                1
            };
        }
    }
    for (prime, col) in large_columns.entries() {
        kinds[col] = match prime {
            LargePrime::Rational(_) => 3,
            LargePrime::Algebraic { .. } => 4,
        };
    }
    let mut occupied = [0usize; 6];
    let mut singletons = [0usize; 6];
    for (&kind, &degree) in kinds.iter().zip(&coverage.degrees) {
        occupied[kind] += usize::from(degree > 0);
        singletons[kind] += usize::from(degree == 1);
    }
    let mut waves = Vec::new();
    for &wave in &coverage.row_waves {
        if wave > 0 {
            waves.resize(waves.len().max(wave), 0usize);
            waves[wave - 1] += 1;
        }
    }
    eprintln!(
        "gnfs: coverage kinds=[rational_base,algebraic_base,special_q,rational_large,algebraic_large,other] occupied={occupied:?} initial_singletons={singletons:?} peel_waves={waves:?} core_rows={} core_columns={}",
        coverage.core_rows, coverage.core_columns
    );
}

/// If p splits into D distinct finite roots, (p) is the product of those
/// ideals. Include this relation without running another special-q sieve.
fn append_free_relations<const D: usize>(
    polynomial: &Polynomial<D>,
    base: &FactorBase,
    tested: &mut HashSet<u32>,
    columns: &mut LargeColumns,
    relations: &mut Vec<Relation>,
) -> usize {
    let start = relations.len();
    let common_limit = base
        .rational_limits
        .large
        .max(base.rational_limits.smooth)
        .min(
            base.algebraic_limits
                .large
                .max(base.algebraic_limits.smooth),
        );
    let mut primes: Vec<_> = base
        .rational
        .iter()
        .copied()
        .chain(base.algebraic.iter().map(|ideal| ideal.p))
        .chain(columns.primes())
        .filter(|&p| p <= common_limit && tested.insert(p))
        .collect();
    primes.sort_unstable();
    for p in primes {
        if polynomial.leading.is_multiple_of(p)
            || polynomial.denominator.is_multiple_of(u64::from(p))
            || base
                .characters
                .iter()
                .any(|character| i64::from(p) == character.prime)
        {
            continue;
        }
        let mut odd_columns = Vec::new();
        let mut large = Vec::new();
        if p <= base.algebraic_limits.smooth {
            let Ok(i) = base.algebraic.binary_search_by_key(&p, |ideal| ideal.p) else {
                continue;
            };
            let roots = &base.algebraic[i].roots;
            if roots.len() != D {
                continue;
            }
            odd_columns.extend(roots.iter().map(|&(_, column)| column));
        } else {
            let roots = polynomial.roots(p);
            if roots.len() != D {
                continue;
            }
            large.extend(
                roots
                    .into_iter()
                    .map(|root| LargePrime::Algebraic { p, root }),
            );
        }
        let (rational, rational_cofactors) = if let Ok(i) = base.rational.binary_search(&p) {
            odd_columns.push(base.rational_start + i);
            (vec![(i, 1)], [None; 2])
        } else {
            large.push(LargePrime::Rational(p));
            (Vec::new(), [Some(p), None])
        };
        for (i, character) in base.characters.iter().enumerate() {
            if character.negative(i64::from(p), 0) == Some(true) {
                odd_columns.push(base.character_start + i);
            }
        }
        let mut relation = Relation {
            points: vec![(i64::from(p), 0)],
            rational_squares: Vec::new(),
            rational_cofactors,
            rational,
            odd_columns,
        };
        columns.assign_ideals(&mut relation, large);
        relations.push(relation);
    }
    relations.len() - start
}

type PartialRelation = (Relation, [Option<LargePrime>; 4]);

#[derive(Clone, Copy)]
struct SieveTask {
    q: u32,
    root: u32,
    target: Option<LargePrime>,
}

struct RelationSieve<'a, const D: usize> {
    polynomial: &'a Polynomial<D>,
    base: &'a FactorBase<'a>,
    area: SieveArea,
    rational_roots: &'a [Root],
    algebraic_roots: &'a [Root],
    repair_reference: u32,
}

fn sieve_workspaces(options: &GnfsOptions) -> Vec<LatticeWorkspace> {
    (0..options.gnfs_threads)
        .map(|_| LatticeWorkspace::default())
        .collect()
}

impl<const D: usize> RelationSieve<'_, D> {
    fn batch(
        &self,
        tasks: &[SieveTask],
        seen: &HashSet<(i64, i64)>,
        workspaces: &mut [LatticeWorkspace],
        control: &dyn SieveControl,
    ) -> Vec<Vec<PartialRelation>> {
        tasks
            .iter()
            .zip(workspaces)
            .map(|(&task, workspace)| self.collect(task, seen, workspace, control))
            .collect()
    }

    fn collect(
        &self,
        task: SieveTask,
        seen: &HashSet<(i64, i64)>,
        workspace: &mut LatticeWorkspace,
        control: &dyn SieveControl,
    ) -> Vec<PartialRelation> {
        if control.checkpoint().is_none() {
            return Vec::new();
        }
        let SieveTask { q, root, target } = task;
        let mut candidates = Vec::new();
        let mut survivors = Vec::new();
        let mut rational_arena = Vec::new();
        let mut algebraic_factors = Vec::new();
        let mut relations = Vec::new();
        let mut r_gap_limit = self.base.rational_limits.score_gap(D != 3);
        let mut a_gap_limit = self.base.algebraic_limits.score_gap(D != 3);
        let mut area = self.area;
        if let Some(target) = target {
            let (limits, gap) = match target {
                LargePrime::Rational(_) => (&self.base.rational_limits, &mut r_gap_limit),
                LargePrime::Algebraic { .. } => (&self.base.algebraic_limits, &mut a_gap_limit),
            };
            *gap = limits.score_gap(false) + (q as f32).ln();
            area = area.for_determinant(self.repair_reference, q);
        }
        let mut lattice = Lattice::new(
            q,
            root,
            self.polynomial.skew,
            area,
            self.rational_roots,
            self.algebraic_roots,
            workspace,
        );
        let SieveArea { radius, height, .. } = lattice.area();
        let width = (2 * radius + 1) as usize;
        let mut rational_scores = vec![0; width];
        let mut algebraic_scores = vec![0; width];
        let mut candidate_slots = vec![usize::MAX; width];
        let mut candidate_positions = Vec::new();
        let mut rational_primes = Vec::new();
        let mut algebraic_primes = Vec::new();
        let norms = self.polynomial.norms(lattice.point_bounds(radius, height));
        // When b = 0, a is a multiple of q, so the pair cannot be coprime.
        let minimum_rational_score = score_floor(norms.minimum_rational_score(r_gap_limit));
        let (a_step, b_step) = lattice.row_step();
        let rational_step = norms.rational_word(a_step, b_step);
        let word_score = rational_step.map(|_| WordScore::new(r_gap_limit));
        for v in 0..=height {
            if control.checkpoint().is_none() {
                return Vec::new();
            }
            lattice.sieve_next_row(&mut rational_scores, &mut algebraic_scores);
            let (a_start, b_start) = lattice.row_start(v);
            let rational_line = norms
                .rational_word(a_start, b_start)
                .zip(rational_step)
                .filter(|&(start, step)| {
                    step.checked_mul((width - 1) as i128)
                        .and_then(|end| start.checked_add(end))
                        .is_some()
                });
            // A reduced pair cannot have two even lattice coordinates.
            let (first, stride) = if v == 0 {
                (radius as usize + 1, 2)
            } else if v & 1 == 0 {
                (((radius as usize) ^ 1) & 1, 2)
            } else {
                (0, 1)
            };
            for i in (first..width).step_by(stride) {
                let r_score = rational_scores[i];
                if r_score < minimum_rational_score {
                    continue;
                }
                // Test the affine rational norm against integer cutoffs
                // before evaluating the algebraic norm or normalizing (a,b).
                let word = rational_line.map(|(start, step)| start + step * i as i128);
                if let (Some(value), Some(scores)) = (word, &word_score)
                    && !scores.fits(value, r_score)
                {
                    continue;
                }
                let r_score = log_score(r_score);
                let raw_a = a_start + a_step * i as i64;
                let raw_b = b_start + b_step * i as i64;
                if raw_b == 0 || (raw_a | raw_b) & 1 == 0 {
                    continue;
                }
                let (a, b) = if raw_b < 0 {
                    (-raw_a, -raw_b)
                } else {
                    (raw_a, raw_b)
                };
                let pair = (a, b);
                let rational = if let Some(value) = word {
                    Norm::Word(if raw_b < 0 { -value } else { value })
                } else {
                    let Some(value) = norms.rational(a, b, r_score + r_gap_limit) else {
                        continue;
                    };
                    if !value.fits_gap(r_score, r_gap_limit) {
                        continue;
                    }
                    value
                };
                let a_score = algebraic_scores[i];
                let algebraic = norms.algebraic(a, b);
                let a_score = log_score(a_score);
                if !algebraic.fits_gap(a_score, a_gap_limit)
                    || (D == 3
                        && !rational.fits_gap(r_score, LOG_TOLERANCE)
                        && !algebraic.fits_gap(a_score, LOG_TOLERANCE))
                {
                    continue;
                }
                if a.gcd(&b) != 1 || seen.contains(&pair) {
                    continue;
                }
                candidate_slots[i] = candidates.len();
                candidate_positions.push(i);
                candidates.push((i, pair, rational, algebraic));
            }
            if candidates.is_empty() {
                continue;
            }
            lattice.rational_factors(&candidate_slots, &candidate_positions, &mut rational_primes);
            candidate_positions.clear();
            rational_arena.clear();
            for ((i, pair, r_norm, a_norm), primes) in candidates.drain(..).zip(&rational_primes) {
                candidate_slots[i] = usize::MAX;
                if let Some(rational) =
                    rational_part::<D>(r_norm, primes, self.base, target, &mut rational_arena)
                {
                    candidate_slots[i] = survivors.len();
                    candidate_positions.push(i);
                    survivors.push((i, pair, rational, a_norm));
                }
            }
            if survivors.is_empty() {
                continue;
            }
            // Only rational survivors need algebraic prime hits and exact
            // algebraic cofactoring.
            lattice.algebraic_factors(
                &candidate_slots,
                &candidate_positions,
                &mut algebraic_primes,
            );
            candidate_positions.clear();
            for ((i, pair, rational, algebraic), primes) in
                survivors.drain(..).zip(&algebraic_primes)
            {
                candidate_slots[i] = usize::MAX;
                let factors = &rational_arena[rational.factors.clone()];
                if let Some(relation) = complete_relation(
                    pair,
                    (rational, factors),
                    algebraic,
                    primes,
                    self.base,
                    self.polynomial,
                    target,
                    &mut algebraic_factors,
                ) {
                    if relations.len().is_multiple_of(64)
                        && control
                            .memory(
                                5,
                                (relations.len() + 64).saturating_mul(
                                    4096 + self.polynomial.m.bits() as usize * D * 4,
                                ),
                            )
                            .is_none()
                    {
                        return Vec::new();
                    }
                    relations.push(relation);
                }
            }
        }
        relations
    }
}

fn rational_sieve_roots<const D: usize>(polynomial: &Polynomial<D>, primes: &[u32]) -> Vec<Root> {
    let mut roots = Vec::new();
    for &p in primes {
        let weight = prime_weight(p);
        let p = i64::from(p);
        let mut modulus = p;
        while modulus <= PRIME_POWER_LIMIT {
            let (a, b) = polynomial.rational_coefficients_mod(modulus);
            roots.push(Root::new(modulus, a, b, p as u32, weight));
            modulus *= p;
        }
    }
    roots
}

fn add_algebraic_root<const D: usize>(
    polynomial: &Polynomial<D>,
    p: u32,
    root: u32,
    derivative: i64,
    roots: &mut Vec<Root>,
) -> bool {
    if derivative != 0 {
        algebraic_sieve_roots(polynomial, p, root, derivative, roots);
        return true;
    }
    if D != 4 || p > 1024 {
        return false;
    }
    // A multiple root whose value has valuation one gives an Eisenstein
    // local factor. All primitive hits in this branch have valuation one,
    // so there is exactly one degree-one ideal and no higher progression.
    let modulus = i64::from(p).pow(2);
    let projective = root == p;
    let value = if projective {
        polynomial.reciprocal_mod(0, modulus)
    } else {
        polynomial.value_mod(i64::from(root), modulus)
    };
    if value == 0 {
        return false;
    }
    let (a, b) = if projective {
        (0, 1)
    } else {
        (1, -i64::from(root))
    };
    roots.push(Root::new(i64::from(p), a, b, p, prime_weight(p)));
    true
}

fn algebraic_sieve_roots<const D: usize>(
    polynomial: &Polynomial<D>,
    p: u32,
    root: u32,
    derivative: i64,
    roots: &mut Vec<Root>,
) {
    let weight = prime_weight(p);
    // For a root at infinity, lift b/a starting at zero instead of a/b.
    let projective = root == p;
    let p = i64::from(p);
    let inverse = derivative.extended_gcd(&p).x;
    let mut residue = i64::from(root % p as u32);
    let mut modulus = p;
    loop {
        roots.push(Root::new(
            modulus,
            if projective { -residue } else { 1 },
            if projective { 1 } else { -residue },
            p as u32,
            weight,
        ));
        let next = modulus * p;
        if next > PRIME_POWER_LIMIT {
            break;
        }
        let value = if projective {
            polynomial.reciprocal_mod(residue, next)
        } else {
            polynomial.value_mod(residue, next)
        };
        let correction = (-(value / modulus) * inverse).rem_euclid(p);
        residue += correction * modulus;
        modulus = next;
    }
}

struct RationalPart {
    negative: bool,
    squares: Vec<u32>,
    large: [Option<u32>; 2],
    factors: std::ops::Range<usize>,
}

fn rational_part<const D: usize>(
    rational: Norm,
    primes: &[u32],
    base: &FactorBase,
    target: Option<LargePrime>,
    arena: &mut Vec<(u32, u64)>,
) -> Option<RationalPart> {
    let start = arena.len();
    let part = (|| {
        let mut squares = Vec::new();
        let (negative, mut remaining) = rational.into_parts();
        for &prime in primes {
            let count = remaining.strip(prime);
            if count > 0 {
                arena.push((prime, count));
            }
        }
        // A targeted rational q is already guaranteed by the lattice.
        let mut rational_target = None;
        if let Some(LargePrime::Rational(p)) = target {
            let count = remaining.strip(p);
            if count == 0 {
                return None;
            }
            squares.extend(std::iter::repeat_n(p, (count / 2) as usize));
            rational_target = (!count.is_multiple_of(2)).then_some(p);
        }
        let mut large = base.rational_limits.large_primes(
            &remaining,
            D != 3 && !matches!(target, Some(LargePrime::Rational(_))),
            &base.cofactor_primes,
        )?;
        if let Some(p) = rational_target {
            *large.iter_mut().find(|slot| slot.is_none())? = Some(p);
        }
        Some(RationalPart {
            negative,
            squares,
            large,
            factors: start..arena.len(),
        })
    })();
    if part.is_none() {
        arena.truncate(start);
    }
    part
}

#[allow(clippy::too_many_arguments)]
fn complete_relation<const D: usize>(
    (a, b): (i64, i64),
    (rational, r_factors): (RationalPart, &[(u32, u64)]),
    algebraic: Norm,
    a_primes: &[u32],
    base: &FactorBase,
    polynomial: &Polynomial<D>,
    target: Option<LargePrime>,
    a_factors: &mut Vec<(u32, bool)>,
) -> Option<PartialRelation> {
    let (a_negative, mut a_remaining) = algebraic.into_parts();
    a_factors.clear();
    for &prime in a_primes {
        let count = a_remaining.strip(prime);
        if count > 0 {
            a_factors.push((prime, !count.is_multiple_of(2)));
        }
    }
    let mut algebraic_target = None;
    if let Some(ideal @ LargePrime::Algebraic { p, root }) = target {
        let count = a_remaining.strip(p);
        if count == 0 || (a - b * i64::from(root)).rem_euclid(i64::from(p)) != 0 {
            return None;
        }
        algebraic_target = (!count.is_multiple_of(2)).then_some(ideal);
    }
    let a_large = base.algebraic_limits.large_primes(
        &a_remaining,
        D != 3 && !matches!(target, Some(LargePrime::Algebraic { .. })),
        &base.cofactor_primes,
    )?;
    let RationalPart {
        negative,
        squares,
        large: r_large,
        ..
    } = rational;
    // Allocate the final parities only after both leftover norms qualify.
    let mut odd_columns = Vec::new();
    if negative {
        odd_columns.push(0);
    }
    if a_negative {
        odd_columns.push(1);
    }
    // Nonmonic polynomials need even parity to cancel fixed denominator ideals.
    if D != 3 {
        odd_columns.push(2);
    }
    let mut exponents = Vec::with_capacity(r_factors.len());
    for &(prime, count) in r_factors {
        let i = base.rational.binary_search(&prime).ok()?;
        exponents.push((i, count));
        if !count.is_multiple_of(2) {
            odd_columns.push(i + base.rational_start);
        }
    }
    for &(prime, odd) in a_factors.iter() {
        let i = base
            .algebraic
            .binary_search_by_key(&prime, |ideal| ideal.p)
            .ok()?;
        let p = i64::from(prime);
        let &(_, column) = base.algebraic[i].roots.iter().find(|&&(r, _)| {
            if r == prime {
                b.rem_euclid(p) == 0
            } else {
                (a - b * i64::from(r)).rem_euclid(p) == 0
            }
        })?;
        if odd {
            odd_columns.push(column);
        }
    }
    let mut large = [None; 4];
    for (slot, p) in large.iter_mut().zip(r_large.into_iter().flatten()) {
        *slot = Some(LargePrime::Rational(p));
    }
    for p in a_large.into_iter().flatten() {
        if polynomial.leading.is_multiple_of(p) {
            return None;
        }
        let modulus = i64::from(p);
        let inverse = b.extended_gcd(&modulus).x;
        let root = (a.rem_euclid(modulus) * inverse).rem_euclid(modulus);
        if polynomial.derivative_mod(root, modulus) == 0 {
            return None;
        }
        *large.iter_mut().find(|slot| slot.is_none())? = Some(LargePrime::Algebraic {
            p,
            root: root as u32,
        });
    }
    if let Some(ideal) = algebraic_target {
        *large.iter_mut().find(|slot| slot.is_none())? = Some(ideal);
    }

    for (i, character) in base.characters.iter().enumerate() {
        if character.negative(a, b)? {
            odd_columns.push(base.character_start + i);
        }
    }
    Some((
        Relation {
            points: vec![(a, b)],
            rational_squares: squares,
            rational_cofactors: if D == 3 { [None; 2] } else { r_large },
            rational: exponents,
            odd_columns,
        },
        large,
    ))
}

struct SolveOptions {
    columns: usize,
    require_excess: bool,
    stats: bool,
    workers: usize,
}

fn solve<const D: usize>(
    n: &BigUint,
    polynomial: &Polynomial<D>,
    base: &FactorBase,
    relations: &[Relation],
    checked: &mut HashSet<Vec<usize>>,
    options: SolveOptions,
    control: &dyn SieveControl,
) -> Option<BigUint> {
    control.checkpoint()?;

    let started = options.stats.then(Instant::now);
    let filtered = filter::prepare(
        relations,
        options.columns,
        options.require_excess,
        (D == 4).then_some(160),
        control,
    )?;
    if let Some(started) = started {
        eprintln!(
            "gnfs: filter input_rows={} occupied_columns={} initial_singletons={} core_rows={} core_columns={} purged_rows={} merged_rows={} merged_columns={} filter_s={:.3}",
            relations.len(),
            filtered.occupied,
            filtered.initial_singletons,
            filtered.core_rows,
            filtered.core_columns,
            filtered.purged_rows,
            filtered.rows.len(),
            filtered.columns,
            started.elapsed().as_secs_f64()
        );
    }
    if options.require_excess && filtered.core_rows <= filtered.core_columns {
        return None;
    }
    let linear_start = options.stats.then(Instant::now);
    let kernel = wiedemann::kernel(
        &filtered.rows,
        filtered.columns,
        options.workers,
        42,
        options.stats,
        control,
    );
    let linear_seconds = linear_start.map_or(0.0, |start| start.elapsed().as_secs_f64());
    let mut tested = 0;
    for dependency in kernel.iter().flat_map(|kernel| kernel.dependencies()) {
        control.checkpoint()?;
        let dependency = filter::sort_and_cancel(
            dependency
                .flat_map(|i| filtered.rows[i].sources.iter().copied())
                .collect(),
        );
        if dependency.is_empty() || !checked.insert(dependency.clone()) {
            continue;
        }
        let start = options.stats.then(Instant::now);
        let factor = dependency_factor(
            n,
            polynomial,
            base,
            relations,
            &dependency,
            options.workers,
            control,
        );
        tested += 1;
        if let Some(start) = start {
            eprintln!(
                "gnfs: dependency={tested} source_rows={} linear_algebra_s={linear_seconds:.3} square_root_and_checks_s={:.3} factor={}",
                dependency.len(),
                start.elapsed().as_secs_f64(),
                factor.is_some()
            );
        }
        if factor.is_some() {
            return factor;
        }
        if tested == 48 {
            break;
        }
    }
    if options.stats {
        eprintln!("gnfs: dependencies_checked={tested} linear_algebra_s={linear_seconds:.3}");
    }
    None
}

fn dependency_factor<const D: usize>(
    n: &BigUint,
    polynomial: &Polynomial<D>,
    base: &FactorBase,
    relations: &[Relation],
    dependency: &[usize],
    _workers: usize,
    control: &dyn SieveControl,
) -> Option<BigUint> {
    control.checkpoint()?;

    let mut exponents = vec![0u64; base.rational.len()];
    let mut large_exponents = BTreeMap::new();
    let modulus = BigInt::from(n.clone());
    let scale = BigUint::from(polynomial.denominator).modinv(n)? * polynomial.leading % n;
    let theta = (BigInt::from(scale.clone()) * &polynomial.m).mod_floor(&modulus);
    let derivative = polynomial.derivative();
    let derivative_at_m = polynomial
        .evaluate(&derivative, &theta)
        .mod_floor(&modulus)
        .into_parts()
        .1;
    let mut rational_root = derivative_at_m;
    let mut pairs = Vec::with_capacity(dependency.len());
    for &index in dependency {
        control.checkpoint()?;
        let relation = &relations[index];
        for &(index, count) in &relation.rational {
            exponents[index] += count;
        }
        for &prime in &relation.rational_squares {
            rational_root = (rational_root * prime) % n;
        }
        for prime in relation.rational_cofactors.into_iter().flatten() {
            *large_exponents.entry(prime).or_insert(0u64) += 1;
        }
        pairs.extend_from_slice(&relation.points);
    }
    if !scale.is_one() {
        let scaled = pairs.iter().filter(|&&(_, b)| b != 0).count();
        if !scaled.is_multiple_of(2) {
            return None;
        }
        rational_root = rational_root * scale.modpow(&(scaled / 2).into(), n) % n;
    }
    for (prime, exponent) in base
        .rational
        .iter()
        .copied()
        .zip(exponents)
        .chain(large_exponents)
    {
        if !exponent.is_multiple_of(2) {
            return None;
        }
        if exponent != 0 {
            rational_root =
                (rational_root * BigUint::from(prime).modpow(&(exponent / 2).into(), n)) % n;
        }
    }

    // f'(alpha)^2 clears denominators of roots that lie in the maximal order.
    let coefficient_bits = polynomial.monic.iter().map(BigInt::bits).max().unwrap_or(0) as usize;
    let product_bytes = pairs
        .len()
        .saturating_add(1)
        .saturating_mul(128 + (D - 1) * coefficient_bits)
        .saturating_mul(D * 8);
    control.memory(6, product_bytes)?;
    let product = relation_product(polynomial, &pairs, control)?;
    let gamma = polynomial.multiply(&product, &polynomial.square(&derivative));
    let root = polynomial.square_root(&gamma, control)?;
    let algebraic_root = polynomial
        .evaluate(&root, &theta)
        .mod_floor(&modulus)
        .into_parts()
        .1;
    if (&algebraic_root * &algebraic_root) % n != (&rational_root * &rational_root) % n {
        return None;
    }
    [
        distance(&algebraic_root, &rational_root),
        algebraic_root + rational_root,
    ]
    .iter()
    .map(|value| value.gcd(n))
    .find(|d| !d.is_one() && d != n)
}

fn relation_product<const D: usize>(
    polynomial: &Polynomial<D>,
    pairs: &[(i64, i64)],
    control: &dyn SieveControl,
) -> Option<Element<D>> {
    control.checkpoint()?;
    if pairs.is_empty() {
        return Some(std::array::from_fn(|i| {
            if i == 0 {
                BigInt::one()
            } else {
                BigInt::zero()
            }
        }));
    }
    if let [(a, b)] = pairs {
        return Some(std::array::from_fn(|i| match i {
            0 => BigInt::from(*a) * if *b == 0 { 1 } else { polynomial.leading },
            1 => (-b).into(),
            _ => BigInt::zero(),
        }));
    }
    let (left, right) = pairs.split_at(pairs.len() / 2);
    Some(polynomial.multiply(
        &relation_product(polynomial, left, control)?,
        &relation_product(polynomial, right, control)?,
    ))
}

pub(super) fn round_options<E>(
    bits: u64,
    round: u32,
    budget: u32,
) -> Result<GnfsOptions, crate::Error<E>> {
    let mut options = GnfsOptions {
        gnfs_special_qs: budget,
        ..Default::default()
    };
    if round > 0 {
        let profile = SieveProfile::for_size(bits);
        let scale = 1u32
            .checked_shl(round)
            .ok_or_else(|| crate::range("GNFS factor-base parameter exceeds integer range"))?;
        let grow = |bound: u32| {
            bound
                .checked_mul(scale)
                .filter(|&b| b <= u32::MAX / 32)
                .ok_or_else(|| crate::range("GNFS cofactor parameter exceeds integer range"))
        };
        options.gnfs_bound = Some(grow(profile.algebraic_bound)?);
        options.gnfs_rational_bound = Some(grow(profile.rational_bound)?);
        options.gnfs_radius = Some(
            profile
                .radius
                .saturating_mul(1u32 << round.min(3))
                .min(MAX_RADIUS),
        );
    }
    Ok(options)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valuation_one_multiple_roots_have_one_sieve_progression() {
        let affine = polynomial::Quartic::new(1.into(), 1, 1, [2, 0, 0, 0].map(BigInt::from), 1);
        let projective =
            polynomial::Quartic::new(1.into(), 1, 2, [1, 0, 0, 0].map(BigInt::from), 1);
        let ambiguous = polynomial::Quartic::new(1.into(), 1, 1, [4, 0, 0, 0].map(BigInt::from), 1);
        let mut roots = Vec::new();
        assert!(add_algebraic_root(&affine, 2, 0, 0, &mut roots));
        assert!(add_algebraic_root(&projective, 2, 2, 0, &mut roots));
        assert!(!add_algebraic_root(&ambiguous, 2, 0, 0, &mut roots));
        assert_eq!(roots.len(), 2);
        for i in (0..16).step_by(2) {
            assert_eq!(affine.value_mod(i, 4), 2);
            assert_eq!(projective.reciprocal_mod(i, 4), 2);
        }
    }

    #[test]
    fn quadratic_character_table_matches_eulers_criterion() {
        for p in [53u32, 263, 997] {
            let character = Character::new(p, 7);
            for a in -10..i64::from(p) {
                let value = (a - 21).rem_euclid(i64::from(p)) as u64;
                let expected = (value != 0)
                    .then(|| finite::pow(value, u64::from((p - 1) / 2), u64::from(p)) != 1);
                assert_eq!(character.negative(a, 3), expected);
            }
        }
    }

    #[test]
    fn targeted_rational_prime_reuses_its_column_and_accounts_for_squares() {
        let polynomial =
            polynomial::Quartic::new(16.into(), 3, 2, [1, 4, -2, 1].map(BigInt::from), 2);
        let base = FactorBase {
            rational: &[],
            algebraic: Vec::new(),
            characters: Vec::new(),
            character_start: 3,
            rational_start: 3,
            rational_limits: SideLimits {
                smooth: 47,
                large: 101,
                cofactor_cap: None,
            },
            algebraic_limits: SideLimits {
                smooth: 47,
                large: 101,
                cofactor_cap: None,
            },
            cofactor_primes: PrimeLookup::new(101),
        };
        let p = LargePrime::Rational(53);
        let mut rejected = vec![(3, 1)];
        assert!(
            rational_part::<4>(Norm::Word(2 * 251), &[2], &base, None, &mut rejected).is_none()
        );
        assert_eq!(rejected, vec![(3, 1)]);
        let classify = |value| {
            let mut arena = Vec::new();
            let rational =
                rational_part::<4>(Norm::Word(value), &[], &base, Some(p), &mut arena).unwrap();
            let factors = &arena[rational.factors.clone()];
            complete_relation(
                (1, 1),
                (rational, factors),
                Norm::Word(1),
                &[],
                &base,
                &polynomial,
                Some(p),
                &mut Vec::new(),
            )
            .unwrap()
        };
        let (mut once, primes) = classify(53 * 79);
        let mut columns = LargeColumns::new(base.columns());
        columns.assign(&mut once, primes);
        let existing = columns.column(p).unwrap();
        assert!(once.odd_columns.contains(&existing));

        let (mut twice, primes) = classify(53 * 53 * 79);
        columns.assign(&mut twice, primes);
        assert!(!twice.odd_columns.contains(&existing));
        assert_eq!(twice.rational_squares, [53]);
        assert_eq!(twice.rational_cofactors, [Some(79), None]);
    }

    #[test]
    fn nonmonic_quartic_completes_a_native_factorization() {
        let p = BigUint::from(367u32);
        let q = BigUint::from(383u32);
        let n = &p * &q;
        let primes = crate::sieve_factor::primes_up_to(1000);
        let mut polynomial =
            polynomial::Quartic::new(16.into(), 3, 2, [1, 4, -2, 1].map(BigInt::from), 2);
        polynomial.inert_prime = primes
            .iter()
            .copied()
            .filter(|&p| p > 2)
            .find(|&p| finite::irreducible_quartic(polynomial.reduced_coefficients(p), p))
            .unwrap();
        let options = GnfsOptions {
            gnfs_bound: Some(211),
            gnfs_radius: Some(32),
            gnfs_special_qs: 128,
            gnfs_q_min: Some(5),
            gnfs_threads: 2,
            ..GnfsOptions::default()
        };
        let prepared = prepare_sieve(
            &polynomial,
            &primes,
            SieveProfile::for_size(n.bits()),
            &options,
            &crate::sieve_factor::NoControl,
        )
        .unwrap();
        let factor = sieve_polynomial(
            &n,
            &polynomial,
            prepared,
            &options,
            &crate::sieve_factor::NoControl,
        );
        assert!(factor == Some(p) || factor == Some(q), "{factor:?}");
    }

    #[test]
    fn free_relation_records_the_prime_on_both_sides_without_rational_scaling() {
        let polynomial =
            polynomial::Quartic::new(16.into(), 3, 2, [1, 4, -2, 1].map(BigInt::from), 2);
        let p = (5..1000)
            .filter(|&p| finite::is_prime(u64::from(p)))
            .find(|&p| polynomial.roots(p).len() == 4)
            .unwrap();
        let base = FactorBase {
            rational: &[p],
            algebraic: vec![AlgebraicPrime {
                p,
                roots: polynomial
                    .roots(p)
                    .into_iter()
                    .enumerate()
                    .map(|(i, r)| (r, 4 + i))
                    .collect(),
            }],
            characters: Vec::new(),
            character_start: 8,
            rational_start: 3,
            rational_limits: SideLimits {
                smooth: p,
                large: p,
                cofactor_cap: None,
            },
            algebraic_limits: SideLimits {
                smooth: p,
                large: p,
                cofactor_cap: None,
            },
            cofactor_primes: PrimeLookup::new(p),
        };
        let mut tested = HashSet::new();
        let mut columns = LargeColumns::new(base.columns());
        let mut relations = Vec::new();
        assert_eq!(
            append_free_relations(
                &polynomial,
                &base,
                &mut tested,
                &mut columns,
                &mut relations
            ),
            1
        );
        assert_eq!(
            append_free_relations(
                &polynomial,
                &base,
                &mut tested,
                &mut columns,
                &mut relations
            ),
            0
        );
        assert_eq!(relations[0].rational, [(0, 1)]);
        assert_eq!(relations[0].odd_columns, [3, 4, 5, 6, 7]);
        assert_eq!(
            relation_product(
                &polynomial,
                &relations[0].points,
                &crate::sieve_factor::NoControl
            )
            .unwrap(),
            [BigInt::from(p), 0.into(), 0.into(), 0.into()]
        );
    }
}
