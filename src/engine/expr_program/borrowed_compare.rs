//! Borrow text slices at comparison boundaries; mixed domains keep Value coercion.
use super::*;

type SubstringBounds = Option<(i64, Option<i64>)>;

const BOUND_EXPRESSIONS: usize = 4;
const BOUND_ENTRIES: usize = 32;

struct BoundEntry {
    key: [i64; 2],
    value: SubstringBounds,
}

struct BoundExpression {
    node: usize,
    columns: [Option<usize>; 2],
    cache: [Option<BoundEntry>; BOUND_ENTRIES],
    misses: u8,
    reused: bool,
}

pub(super) struct PairSubstringBounds {
    expressions: smallvec::SmallVec<[BoundExpression; BOUND_EXPRESSIONS]>,
}

impl PairSubstringBounds {
    pub(super) fn compile(root: &ExprNode, admit: impl FnOnce(usize) -> bool) -> Option<Box<Self>> {
        fn visit(node: &ExprNode, expressions: &mut PairSubstringBounds) {
            let ExprNode::Binary {
                left, op, right, ..
            } = node
            else {
                return;
            };
            if matches!(op, BinaryOp::And | BinaryOp::Or) {
                visit(left, expressions);
                visit(right, expressions);
            } else if crate::parser::boolean::is_comparison!(*op) {
                expressions.add(left);
                expressions.add(right);
            }
        }
        let mut bounds = Self {
            expressions: smallvec::SmallVec::new(),
        };
        visit(root, &mut bounds);
        (!bounds.expressions.is_empty() && admit(std::mem::size_of::<Self>()))
            .then(|| Box::new(bounds))
    }

    fn add(&mut self, node: &ExprNode) {
        if self.expressions.len() == BOUND_EXPRESSIONS {
            return;
        }
        let ExprNode::Function {
            kernel: FunctionKernel::Substring,
            args,
            result_coercion: None,
            ..
        } = node
        else {
            return;
        };
        if !(2..=3).contains(&args.len())
            || !matches!(args[0], ExprNode::Column(_) | ExprNode::Const(_))
            || args[1..]
                .iter()
                .all(|arg| matches!(arg, ExprNode::Column(_) | ExprNode::Const(_)))
        {
            return;
        }
        let mut columns = [None; 2];
        if args[1..]
            .iter()
            .all(|node| collect_bound_inputs(node, &mut columns))
        {
            self.expressions.push(BoundExpression {
                node: node as *const ExprNode as usize,
                columns,
                cache: std::array::from_fn(|_| None),
                misses: 0,
                reused: false,
            });
        }
    }

    fn lookup(
        &mut self,
        node: &ExprNode,
        row: &dyn RowSource,
    ) -> Option<(usize, usize, [i64; 2], Option<SubstringBounds>)> {
        let address = node as *const ExprNode as usize;
        let index = self
            .expressions
            .iter()
            .position(|expr| expr.node == address)?;
        let expr = &mut self.expressions[index];
        // High-cardinality inputs retain the ordinary evaluator after sampling.
        if !expr.reused && usize::from(expr.misses) == BOUND_ENTRIES {
            return None;
        }
        let mut key = [0; 2];
        for (slot, column) in key.iter_mut().zip(expr.columns) {
            if let Some(column) = column {
                let Value::Int(value) = row.value_ref(column)? else {
                    return None;
                };
                *slot = *value;
            }
        }
        let hash = (key[0] as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
            ^ (key[1] as u64).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let slot = (hash ^ (hash >> 32)) as usize & (BOUND_ENTRIES - 1);
        let hit = expr.cache[slot]
            .as_ref()
            .filter(|entry| entry.key == key)
            .map(|entry| entry.value);
        if hit.is_some() {
            expr.reused = true;
        } else if !expr.reused {
            expr.misses += 1;
        }
        Some((index, slot, key, hit))
    }
}

// These expressions have no effects other than diagnostics. A cache entry is
// published only when the ordinary evaluator completes without a diagnostic.
fn collect_bound_inputs(node: &ExprNode, columns: &mut [Option<usize>; 2]) -> bool {
    match node {
        ExprNode::Column(index) => {
            if columns.contains(&Some(*index)) {
                return true;
            }
            let Some(slot) = columns.iter_mut().find(|slot| slot.is_none()) else {
                return false;
            };
            *slot = Some(*index);
            true
        }
        ExprNode::Const(Value::Int(_) | Value::UInt(_) | Value::DecimalCompact(..)) => true,
        ExprNode::Binary {
            left, op, right, ..
        } if matches!(
            op,
            BinaryOp::Add
                | BinaryOp::Sub
                | BinaryOp::Mul
                | BinaryOp::Div
                | BinaryOp::IntDiv
                | BinaryOp::Mod
        ) =>
        {
            collect_bound_inputs(left, columns) && collect_bound_inputs(right, columns)
        }
        ExprNode::Function {
            kernel: FunctionKernel::Floor | FunctionKernel::Ceil,
            args,
            ..
        } if args.len() == 1 => collect_bound_inputs(&args[0], columns),
        _ => false,
    }
}

enum Operand<'a> {
    Value(ValueRef<'a>),
    Text(&'a str),
}

impl<'a> Operand<'a> {
    fn text(&self) -> Option<&str> {
        match self {
            Self::Text(text) => Some(text),
            Self::Value(value) => crate::types::value_str(value.as_value()),
        }
    }

    fn materialize(self) -> ValueRef<'a> {
        match self {
            Self::Value(value) => value,
            Self::Text(text) => ValueRef::Owned(Value::String(text.to_owned())),
        }
    }
}

// Admission reads only immutable leaves, before evaluating either operand.
// A refusal cannot duplicate warnings or side effects in the ordinary path.
fn substring_input<'a>(node: &'a ExprNode, row: &'a dyn RowSource) -> Option<&'a Value> {
    let input = match node {
        ExprNode::SubstringConst { expr, .. } => expr.as_ref(),
        ExprNode::Function {
            kernel: FunctionKernel::Substring,
            args,
            result_coercion: None,
            ..
        } if (2..=3).contains(&args.len()) => &args[0],
        _ => return None,
    };
    let value = match input {
        ExprNode::Column(index) => row.value_ref(*index)?,
        ExprNode::Const(value) => value,
        _ => return None,
    };
    // Admission needs only the tag. The operand reads the slice after both
    // inputs have been checked.
    matches!(
        value,
        Value::Null | Value::String(_) | Value::SmallString(_)
    )
    .then_some(value)
}

fn operand<'a>(
    node: &'a ExprNode,
    input: Option<&'a Value>,
    row: &'a dyn RowSource,
    scratch: &mut EvalScratch,
) -> Result<Operand<'a>, QueryError> {
    let Some(input) = input else {
        return node.eval_ref(row, scratch).map(Operand::Value);
    };
    let Some(text) = crate::types::value_str(input) else {
        return Ok(Operand::Value(ValueRef::Borrowed(input)));
    };
    let (start, len) = match node {
        ExprNode::SubstringConst { start, len, .. } => (*start, *len),
        ExprNode::Function {
            args,
            collation_id,
            suppress_string_truncation,
            ..
        } => {
            let memo = scratch
                .pair_substring_bounds
                .as_mut()
                .and_then(|bounds| bounds.lookup(node, row));
            if let Some((_, _, _, Some(bounds))) = memo {
                return Ok(slice_operand(text, bounds));
            }
            let warnings = memo.map(|_| crate::engine::api::statement_warning_count());
            let mut evaluate = || {
                crate::engine::expr::with_compare_collation(*collation_id, || {
                    let start = args[1].eval(row, scratch)?;
                    if matches!(start, Value::Null) {
                        return Ok(None);
                    }
                    let len = if args.len() == 3 {
                        let len = args[2].eval(row, scratch)?;
                        if matches!(len, Value::Null) {
                            return Ok(None);
                        }
                        Some(len)
                    } else {
                        None
                    };
                    Ok(Some((
                        crate::engine::expr::string_extent_arg(&start),
                        len.as_ref().map(crate::engine::expr::string_extent_arg),
                    )))
                })
            };
            let bounds = if *suppress_string_truncation {
                crate::engine::expr::with_suppressed_expression_warnings(evaluate)
            } else {
                evaluate()
            }?;
            if let Some((index, slot, key, _)) = memo {
                if warnings == Some(crate::engine::api::statement_warning_count()) {
                    let cache = scratch
                        .pair_substring_bounds
                        .as_mut()
                        .expect("active bound cache");
                    cache.expressions[index].cache[slot] = Some(BoundEntry { key, value: bounds });
                }
            }
            return Ok(slice_operand(text, bounds));
        }
        _ => unreachable!(),
    };
    Ok(Operand::Text(crate::engine::expr::mysql_substring_slice(
        text, start, len,
    )))
}

fn slice_operand(text: &str, bounds: SubstringBounds) -> Operand<'_> {
    match bounds {
        Some((start, len)) => {
            Operand::Text(crate::engine::expr::mysql_substring_slice(text, start, len))
        }
        None => Operand::Value(ValueRef::Owned(Value::Null)),
    }
}

// Keep comparison temporaries out of the shared arithmetic dispatcher's
// stack frame; mixed numeric arithmetic remains a separate hot path.
#[inline(never)]
pub(super) fn evaluate(
    left: &ExprNode,
    op: BinaryOp,
    right: &ExprNode,
    semantics: &BinarySemantics,
    row: &dyn RowSource,
    scratch: &mut EvalScratch,
) -> Result<Value, QueryError> {
    let left_input = substring_input(left, row);
    let right_input = substring_input(right, row);
    if left_input.is_none() && right_input.is_none() {
        let left = left.eval_ref(row, scratch)?;
        let right = right.eval_ref(row, scratch)?;
        return semantics.compare(left.as_value(), op, right.as_value());
    }
    {
        let left = operand(left, left_input, row, scratch)?;
        let right = operand(right, right_input, row, scratch)?;
        if let (Some(left), Some(right)) = (left.text(), right.text()) {
            if let Some(value) = semantics.compare_text(left, op, right) {
                return Ok(value);
            }
        }
        // Conversion is deferred until both operands have run. No expression
        // is re-evaluated when an enclosing coercion scope needs the oracle.
        semantics.compare(
            left.materialize().as_value(),
            op,
            right.materialize().as_value(),
        )
    }
}

#[cfg(test)]
mod tests;
