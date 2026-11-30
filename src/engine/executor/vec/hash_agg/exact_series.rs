use super::{
    accumulate_numeric_state, ensure_implicit_single_bucket, AggregateKind, HashAggregateCore,
    QueryError, Value,
};
use crate::engine::executor::select::plan::generate_series_decimal_value;
use crate::util::decimal::ExactDecimal;
use num_bigint::BigInt;

/// Bounds of a non-null arithmetic progression. A decimal scale applies to
/// all three magnitudes, including the step. None denotes a signed integer.
pub(crate) struct ExactSeries {
    pub(crate) start: i128,
    pub(crate) stop: i128,
    pub(crate) step: i128,
    pub(crate) scale: Option<u8>,
}

struct SeriesSummary {
    min: i128,
    max: i128,
    count: i64,
    scale: Option<u8>,
}

impl ExactSeries {
    fn summarize(&self) -> Option<SeriesSummary> {
        let Self {
            start,
            stop,
            step,
            scale,
        } = *self;
        if step == 0 {
            return None;
        }
        if (step > 0 && start > stop) || (step < 0 && start < stop) {
            return Some(SeriesSummary {
                min: 0,
                max: 0,
                count: 0,
                scale,
            });
        }
        let distance = start.abs_diff(stop);
        let stride = step.unsigned_abs();
        // COUNT and ordinality expose a signed BIGINT.
        let count = i64::try_from(distance / stride).ok()?.checked_add(1)?;
        let remainder = (distance % stride) as i128;
        let last = if step > 0 {
            stop - remainder
        } else {
            stop + remainder
        };
        Some(SeriesSummary {
            min: start.min(last),
            max: start.max(last),
            count,
            scale,
        })
    }
}

impl SeriesSummary {
    fn endpoint(&self, value: i128) -> Value {
        match self.scale {
            Some(scale) => generate_series_decimal_value(value, scale),
            None => Value::Int(value as i64),
        }
    }

    fn sum(&self) -> Value {
        let count = i128::from(self.count);
        let scale = self.scale.unwrap_or(0);
        // An even count can be halved first. With an odd count the two
        // endpoints have the same parity, so their sum divides exactly by 2.
        let magnitude = self.min.checked_add(self.max).and_then(|pair| {
            if count % 2 == 0 {
                pair.checked_mul(count / 2)
            } else {
                (pair / 2).checked_mul(count)
            }
        });
        let exact = match magnitude {
            Some(magnitude) => ExactDecimal::from_i128(magnitude, scale),
            None => ExactDecimal::from_big(
                (BigInt::from(self.min) + BigInt::from(self.max)) * count / 2,
                scale,
            ),
        };
        Value::from_exact_decimal(exact)
    }
}

impl HashAggregateCore {
    /// Accept the complete input only if every slot can be populated from a
    /// progression. A rejection preserves both the source and aggregate.
    pub(crate) fn try_consume_exact_series(
        &mut self,
        series: ExactSeries,
        previous_ordinal: Option<i64>,
    ) -> Result<bool, QueryError> {
        use AggregateKind::{Avg, Count, CountStar, Max, Min, Sum};
        if !self.group_columns.is_empty()
            || self.aggs.is_empty()
            || self.aggs.iter().any(|spec| {
                spec.func != CountStar
                    && (!matches!(spec.func, Count | Sum | Avg | Min | Max)
                        || spec.input_column > usize::from(previous_ordinal.is_some()))
            })
            || matches!(
                crate::engine::executor::vec::config::effective_mode(),
                crate::engine::executor::vec::config::VecMode::Off
            )
        {
            return Ok(false);
        }
        let Some(values) = series.summarize() else {
            return Ok(false);
        };
        let count = values.count;
        let ordinals = if let Some(previous) = previous_ordinal {
            let Some(last) = previous.checked_add(count) else {
                return Ok(false);
            };
            Some(SeriesSummary {
                min: i128::from(previous) + 1,
                max: i128::from(last),
                count,
                scale: None,
            })
        } else {
            None
        };
        crate::engine::cancel::check_cancelled()?;
        ensure_implicit_single_bucket(&mut self.partitions[0], self.aggs.len());
        if count > 0 {
            let states = &mut self.partitions[0].buckets[0].aggs;
            let mut sums = [None, None];
            for (state, spec) in states.iter_mut().zip(&self.aggs) {
                if spec.func == CountStar {
                    state.count = count as u64;
                    continue;
                }
                let column = spec.input_column;
                let summary = if column == 0 {
                    &values
                } else {
                    ordinals.as_ref().expect("validated ordinality column")
                };
                match spec.func {
                    Count => state.count = count as u64,
                    Sum | Avg => {
                        let sum = sums[column].get_or_insert_with(|| summary.sum());
                        accumulate_numeric_state(&mut state.sum, sum)?;
                        state.count = count as u64;
                    }
                    Min => state.min = Some(summary.endpoint(summary.min)),
                    Max => state.max = Some(summary.endpoint(summary.max)),
                    _ => unreachable!("validated series aggregate"),
                }
            }
        }
        self.exact_series_input = true;
        self.native_rows_consumed = count as u64;
        self.partitions[0].reconcile_bucket(0);
        self.update_peak_and_maybe_spill()?;
        Ok(true)
    }
}
