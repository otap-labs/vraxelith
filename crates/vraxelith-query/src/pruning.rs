//! Extraction of prunable predicates from DataFusion filter expressions.

use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Between, BinaryExpr, Expr, Operator, expr::InList};

/// Inclusive time range `[lo, hi]` in nanoseconds; `None` means unbounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TimeRange {
    pub lo: Option<i64>,
    pub hi: Option<i64>,
}

impl TimeRange {
    pub fn overlaps(&self, min: i64, max: i64) -> bool {
        self.lo.is_none_or(|lo| max >= lo) && self.hi.is_none_or(|hi| min <= hi)
    }

    fn lower(&mut self, v: i64) {
        self.lo = Some(self.lo.map_or(v, |x| x.max(v)));
    }

    fn upper(&mut self, v: i64) {
        self.hi = Some(self.hi.map_or(v, |x| x.min(v)));
    }
}

/// Timestamp literal in nanoseconds. Values in coarser units are converted
/// exactly; anything that is not a non-null timestamp literal yields `None`.
fn ts_nanos(v: &ScalarValue) -> Option<i64> {
    match v {
        ScalarValue::TimestampNanosecond(Some(x), _) => Some(*x),
        ScalarValue::TimestampMicrosecond(Some(x), _) => x.checked_mul(1_000),
        ScalarValue::TimestampMillisecond(Some(x), _) => x.checked_mul(1_000_000),
        ScalarValue::TimestampSecond(Some(x), _) => x.checked_mul(1_000_000_000),
        _ => None,
    }
}

fn literal(e: &Expr) -> Option<&ScalarValue> {
    match e {
        Expr::Literal(v, _) => Some(v),
        // Casts of literals are normally folded by the optimizer; if not, we
        // simply do not prune on them.
        _ => None,
    }
}

fn is_col(e: &Expr, name: &str) -> bool {
    matches!(e, Expr::Column(c) if c.name == name)
}

fn visit_time(e: &Expr, col: &str, r: &mut TimeRange) {
    match e {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => {
            visit_time(left, col, r);
            visit_time(right, col, r);
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let (op, v) = if is_col(left, col) {
                (*op, literal(right))
            } else if is_col(right, col) {
                match op.swap() {
                    Some(op) => (op, literal(left)),
                    None => return,
                }
            } else {
                return;
            };
            let Some(v) = v.and_then(ts_nanos) else {
                return;
            };
            match op {
                Operator::Eq => {
                    r.lower(v);
                    r.upper(v);
                }
                Operator::Gt | Operator::GtEq => r.lower(v),
                Operator::Lt | Operator::LtEq => r.upper(v),
                _ => {}
            }
        }
        Expr::Between(Between {
            expr,
            negated: false,
            low,
            high,
        }) if is_col(expr, col) => {
            if let Some(lo) = literal(low).and_then(ts_nanos) {
                r.lower(lo);
            }
            if let Some(hi) = literal(high).and_then(ts_nanos) {
                r.upper(hi);
            }
        }
        _ => {}
    }
}

/// Conservative time bounds implied by the conjunction of `filters`.
pub fn extract_time_range(filters: &[Expr], time_col: &str) -> TimeRange {
    let mut r = TimeRange::default();
    for f in filters {
        visit_time(f, time_col, &mut r);
    }
    r
}

fn str_lit(e: &Expr) -> Option<String> {
    match literal(e)? {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s.clone()),
        _ => None,
    }
}

fn visit_trace(e: &Expr) -> Option<Vec<String>> {
    match e {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => {
            if is_col(left, "trace_id") {
                str_lit(right).map(|s| vec![s])
            } else if is_col(right, "trace_id") {
                str_lit(left).map(|s| vec![s])
            } else {
                None
            }
        }
        Expr::InList(InList {
            expr,
            list,
            negated: false,
        }) if is_col(expr, "trace_id") => list.iter().map(str_lit).collect(),
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => match (visit_trace(left), visit_trace(right)) {
            (Some(a), Some(b)) => Some(a.into_iter().filter(|x| b.contains(x)).collect()),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        },
        _ => None,
    }
}

/// Trace ids a row must have one of, if the filters constrain `trace_id` to
/// a finite set of literals.
pub fn extract_trace_ids(filters: &[Expr]) -> Option<Vec<String>> {
    let mut acc: Option<Vec<String>> = None;
    for f in filters {
        if let Some(ids) = visit_trace(f) {
            acc = Some(match acc {
                None => ids,
                Some(prev) => prev.into_iter().filter(|x| ids.contains(x)).collect(),
            });
        }
    }
    acc
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{col, lit};

    fn ts(v: i64) -> Expr {
        lit(ScalarValue::TimestampNanosecond(
            Some(v),
            Some("UTC".into()),
        ))
    }

    #[test]
    fn time_ranges() {
        let f = vec![
            col("timestamp").gt_eq(ts(10)),
            col("timestamp").lt(ts(20)).and(col("x").eq(lit(1))),
        ];
        assert_eq!(
            extract_time_range(&f, "timestamp"),
            TimeRange {
                lo: Some(10),
                hi: Some(20)
            }
        );
        let f = vec![ts(15).lt(col("timestamp"))];
        assert_eq!(
            extract_time_range(&f, "timestamp"),
            TimeRange {
                lo: Some(15),
                hi: None
            }
        );
        let f = vec![col("timestamp").between(ts(1), ts(2))];
        assert_eq!(
            extract_time_range(&f, "timestamp"),
            TimeRange {
                lo: Some(1),
                hi: Some(2)
            }
        );
        // OR cannot be used for pruning.
        let f = vec![col("timestamp").gt(ts(5)).or(col("timestamp").lt(ts(1)))];
        assert_eq!(extract_time_range(&f, "timestamp"), TimeRange::default());
        let r = TimeRange {
            lo: Some(10),
            hi: Some(20),
        };
        assert!(
            r.overlaps(0, 10) && r.overlaps(20, 30) && !r.overlaps(21, 30) && !r.overlaps(0, 9)
        );
    }

    #[test]
    fn trace_ids() {
        assert_eq!(
            extract_trace_ids(&[col("trace_id").eq(lit("ab"))]),
            Some(vec!["ab".into()])
        );
        assert_eq!(
            extract_trace_ids(&[col("trace_id").in_list(vec![lit("a"), lit("b")], false)]),
            Some(vec!["a".into(), "b".into()])
        );
        assert_eq!(
            extract_trace_ids(&[col("trace_id").in_list(vec![lit("a")], true)]),
            None
        );
        assert_eq!(
            extract_trace_ids(&[col("trace_id").eq(lit("a")).or(col("x").eq(lit(1)))]),
            None
        );
        assert_eq!(extract_trace_ids(&[col("span_id").eq(lit("a"))]), None);
    }
}
