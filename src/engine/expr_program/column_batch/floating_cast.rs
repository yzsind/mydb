//! Numeric FLOAT/DOUBLE casts without per-row function dispatch. Potential
//! diagnostics decline the whole batch before the ordered scalar evaluator runs.
use super::*;

pub(super) struct FloatingCast<'a> {
    input: &'a ExprNode,
    single: bool,
    source_float: bool,
    parallel: bool,
}

impl<'a> FloatingCast<'a> {
    pub(super) fn bind(node: &'a ExprNode, schema: &BatchSchema) -> Option<Self> {
        let ExprNode::Function {
            kernel: FunctionKernel::LegacyDeterministic("CAST"),
            args,
            ..
        } = node
        else {
            return None;
        };
        let [input, target] = args.as_slice() else {
            return None;
        };
        let target = text(target)?;
        let single = target.eq_ignore_ascii_case("FLOAT");
        if !single && !target.eq_ignore_ascii_case("DOUBLE") {
            return None;
        }
        let (source_float, parallel) = if let ExprNode::Column(index) = input {
            let field = schema.fields().get(*index)?;
            if field.source.dynamic_parameter
                || field.source.flags
                    & (crate::mysql::protocol::ENUM_FLAG | crate::mysql::protocol::SET_FLAG)
                    != 0
            {
                return None;
            }
            let parallel = match field.column_type {
                ColumnType::Tiny
                | ColumnType::Short
                | ColumnType::MediumInt
                | ColumnType::Long
                | ColumnType::LongLong
                | ColumnType::Bit { .. } => true,
                ColumnType::Decimal { precision, scale } => {
                    !single || precision.saturating_sub(scale) <= 38
                }
                // Validate non-finite values and narrowing overflow at runtime.
                ColumnType::Float | ColumnType::Double => false,
                _ => return None,
            };
            (field.column_type == ColumnType::Float, parallel)
        } else {
            let proof = super::contract(input, schema)?;
            if !matches!(
                proof.domain,
                Domain::Integer(..)
                    | Domain::Unsigned
                    | Domain::Exact
                    | Domain::Approximate
                    | Domain::Null
            ) {
                return None;
            }
            (
                false,
                proof.parallel
                    && matches!(
                        proof.domain,
                        Domain::Integer(..) | Domain::Unsigned | Domain::Null
                    ),
            )
        };
        Some(Self {
            input,
            single,
            source_float,
            parallel,
        })
    }

    pub(super) fn contract(&self) -> Contract {
        Contract {
            domain: Domain::Approximate,
            parallel: self.parallel,
        }
    }

    pub(super) fn workspace(&self, batch: &Batch) -> Option<(usize, usize)> {
        let bytes = batch.num_rows().checked_mul(16)?;
        Some((
            bytes,
            super::workspace(self.input, batch)?
                .1
                .checked_add(bytes.checked_mul(2)?)?
                .checked_add(512)?,
        ))
    }

    pub(super) fn evaluate(&self, batch: &Batch) -> Option<ColumnVector> {
        let input = operand(self.input, batch)?;
        match input.as_ref() {
            ColumnVector::Null { len } => Some(ColumnVector::Null { len: *len }),
            ColumnVector::I64 { data, nulls } => {
                self.convert(data, nulls, |value: &i64| Some(*value as f64))
            }
            ColumnVector::U64 { data, nulls } => {
                self.convert(data, nulls, |value: &u64| Some(*value as f64))
            }
            ColumnVector::F64 { data, nulls } => self.convert(data, nulls, |value: &f64| {
                Some(if self.source_float {
                    f64::from(*value as f32)
                } else {
                    *value
                })
            }),
            ColumnVector::Decimal32 { data, scale, nulls } => {
                self.convert(data, nulls, |value: &i32| {
                    Some(crate::util::decimal::parts_to_f64(
                        i128::from(*value),
                        *scale,
                    ))
                })
            }
            ColumnVector::Decimal64 { data, scale, nulls } => {
                self.convert(data, nulls, |value: &i64| {
                    Some(crate::util::decimal::parts_to_f64(
                        i128::from(*value),
                        *scale,
                    ))
                })
            }
            ColumnVector::Decimal128 { data, scale, nulls } => {
                self.convert(data, nulls, |value: &i128| {
                    Some(crate::util::decimal::parts_to_f64(*value, *scale))
                })
            }
            ColumnVector::DecimalWide { data, scale, nulls } => {
                self.convert(data, nulls, |value: &crate::types::DecimalWide| {
                    crate::util::decimal::format_big_decimal_parts(&value.magnitude, *scale)
                        .parse::<f64>()
                        .ok()
                })
            }
            ColumnVector::Generic { values } => {
                let mut nulls = Bitmap::new_all_valid(values.len());
                for (row, value) in values.iter().enumerate() {
                    if matches!(value, Value::Null) {
                        nulls.set(row, false);
                    }
                }
                self.convert(values, &Some(nulls), |value| {
                    if !matches!(
                        value,
                        Value::Int(_)
                            | Value::UInt(_)
                            | Value::Float(_)
                            | Value::Double(_)
                            | Value::DecimalCompact(..)
                            | Value::Decimal128(..)
                            | Value::DecimalWide(_)
                            | Value::Decimal(_)
                    ) {
                        return None;
                    }
                    if self.source_float {
                        if let Value::Double(value) = value {
                            return Some(f64::from(*value as f32));
                        }
                    }
                    crate::engine::expr::numeric(value).ok()
                })
            }
            _ => None,
        }
    }

    fn convert<T>(
        &self,
        input: &[T],
        nulls: &Option<Bitmap>,
        numeric: impl Fn(&T) -> Option<f64>,
    ) -> Option<ColumnVector> {
        let mut data = crate::engine::executor::mem_budget::try_vec_with_capacity(
            input.len(),
            "floating cast output",
        )
        .ok()?;
        for (chunk_index, chunk) in input.chunks(1024).enumerate() {
            crate::engine::cancel::check_cancelled().ok()?;
            for (offset, value) in chunk.iter().enumerate() {
                if nulls
                    .as_ref()
                    .is_some_and(|bits| !bits.get(chunk_index * 1024 + offset))
                {
                    data.push(0.0);
                    continue;
                }
                // Match the scalar cast's f64 -> f32 conversion, including
                // integers above f64's exact range. Do not cast them directly.
                let number = numeric(value)?;
                let converted = if self.single {
                    f64::from(number as f32)
                } else {
                    number
                };
                if !number.is_finite() || !converted.is_finite() {
                    return None;
                }
                data.push(converted);
            }
        }
        Some(ColumnVector::F64 {
            data,
            nulls: nulls.as_ref().map(Bitmap::try_clone).transpose().ok()?,
        })
    }
}
