//! Evaluate a `Predicate` against a serialized value via a `FieldExtractor`.

use crate::{Op, Predicate};
use serialization::compact::{FieldExtractor, FieldValue};
use serialization::schema::SchemaService;
use std::cell::RefCell;
use std::cmp::Ordering;

const REGEX_CACHE_CAP: usize = 64;

#[derive(Clone, PartialEq, Eq)]
enum RegexKind {
    Like,
    ILike,
    Raw,
}

thread_local! {
    static REGEX_CACHE: RefCell<Vec<(RegexKind, String, Option<regex::Regex>)>> =
        const { RefCell::new(Vec::new()) };
}

fn cached_regex(kind: RegexKind, pattern: &str) -> Option<regex::Regex> {
    REGEX_CACHE.with(|cell| {
        let mut cache = cell.borrow_mut();
        if let Some(idx) = cache
            .iter()
            .position(|(k, p, _)| *k == kind && p == pattern)
        {
            let entry = cache.remove(idx);
            let re = entry.2.clone();
            cache.push(entry);
            return re;
        }
        let compiled = match kind {
            RegexKind::Like => like_to_regex(pattern, false).ok(),
            RegexKind::ILike => like_to_regex(pattern, true).ok(),
            RegexKind::Raw => compile_regex(pattern).ok(),
        };
        if cache.len() >= REGEX_CACHE_CAP {
            cache.remove(0);
        }
        cache.push((kind, pattern.to_string(), compiled.clone()));
        compiled
    })
}

/// Pre-compiled predicate where `Like`, `ILike`, and `Regex` nodes have their
/// `regex::Regex` compiled once up front instead of per-row.
#[derive(Clone, Debug)]
pub enum CompiledPredicate {
    Compare {
        field: String,
        op: Op,
        value: FieldValue,
    },
    And(Vec<CompiledPredicate>),
    Or(Vec<CompiledPredicate>),
    Not(Box<CompiledPredicate>),
    Between {
        field: String,
        from: FieldValue,
        to: FieldValue,
    },
    In {
        field: String,
        values: Vec<FieldValue>,
    },
    RegexMatch {
        field: String,
        regex: Option<regex::Regex>,
    },
    True,
    False,
    MatchNone,
}

impl CompiledPredicate {
    pub fn compile(predicate: &Predicate) -> Self {
        match predicate {
            Predicate::Compare { field, op, value } => Self::Compare {
                field: field.clone(),
                op: *op,
                value: value.clone(),
            },
            Predicate::And(children) => Self::And(children.iter().map(Self::compile).collect()),
            Predicate::Or(children) => Self::Or(children.iter().map(Self::compile).collect()),
            Predicate::Not(inner) => Self::Not(Box::new(Self::compile(inner))),
            Predicate::Between { field, from, to } => Self::Between {
                field: field.clone(),
                from: from.clone(),
                to: to.clone(),
            },
            Predicate::In { field, values } => Self::In {
                field: field.clone(),
                values: values.clone(),
            },
            Predicate::Like { field, expr } => Self::RegexMatch {
                field: field.clone(),
                regex: like_to_regex(expr, false).ok(),
            },
            Predicate::ILike { field, expr } => Self::RegexMatch {
                field: field.clone(),
                regex: like_to_regex(expr, true).ok(),
            },
            Predicate::Regex { field, regex } => Self::RegexMatch {
                field: field.clone(),
                regex: compile_regex(regex).ok(),
            },
            Predicate::True => Self::True,
            Predicate::False => Self::False,
            Predicate::Sql(_) | Predicate::MatchNone => Self::MatchNone,
            Predicate::Paging { inner, .. } => match inner {
                Some(inner_pred) => Self::compile(inner_pred),
                None => Self::True,
            },
            Predicate::Partition { target, .. } => Self::compile(target),
        }
    }

    pub fn matches(&self, value: &[u8], schemas: &SchemaService, ex: &dyn FieldExtractor) -> bool {
        match self {
            Self::Compare {
                field,
                op,
                value: pv,
            } => eval_compare(
                &ex.extract(value, schemas, &crate::sql::bare_col(field)),
                *op,
                pv,
            ),
            Self::And(children) => children.iter().all(|c| c.matches(value, schemas, ex)),
            Self::Or(children) => children.iter().any(|c| c.matches(value, schemas, ex)),
            Self::Not(inner) => !inner.matches(value, schemas, ex),
            Self::Between { field, from, to } => eval_between(
                &ex.extract(value, schemas, &crate::sql::bare_col(field)),
                from,
                to,
            ),
            Self::In { field, values } => {
                let fv = ex.extract(value, schemas, &crate::sql::bare_col(field));
                values.iter().any(|v| fv.equals(v))
            }
            Self::RegexMatch { field, regex } => match (
                ex.extract(value, schemas, &crate::sql::bare_col(field)),
                regex,
            ) {
                (FieldValue::Str(s), Some(re)) => re.is_match(&s),
                _ => false,
            },
            Self::True => true,
            Self::False | Self::MatchNone => false,
        }
    }

    pub fn matches_fields(&self, fields: &[(String, FieldValue)]) -> bool {
        let get = |name: &str| {
            if let Some((_, v)) = fields.iter().find(|(k, _)| k == name) {
                return Some(v);
            }
            let b = crate::sql::bare_col(name);
            fields.iter().find(|(k, _)| *k == b).map(|(_, v)| v)
        };
        match self {
            Self::Compare {
                field,
                op,
                value: pv,
            } => get(field)
                .map(|fv| eval_compare(fv, *op, pv))
                .unwrap_or(false),
            Self::And(children) => children.iter().all(|c| c.matches_fields(fields)),
            Self::Or(children) => children.iter().any(|c| c.matches_fields(fields)),
            Self::Not(inner) => !inner.matches_fields(fields),
            Self::Between { field, from, to } => get(field)
                .map(|fv| eval_between(fv, from, to))
                .unwrap_or(false),
            Self::In { field, values } => get(field)
                .map(|fv| values.iter().any(|v| fv.equals(v)))
                .unwrap_or(false),
            Self::RegexMatch { field, regex } => match (get(field), regex) {
                (Some(FieldValue::Str(s)), Some(re)) => re.is_match(s),
                _ => false,
            },
            Self::True => true,
            Self::False | Self::MatchNone => false,
        }
    }

    pub fn matches_join(
        &self,
        left_tbl: &str,
        left_alias: Option<&str>,
        lf: &[(String, FieldValue)],
        right_tbl: &str,
        right_alias: Option<&str>,
        rf: &[(String, FieldValue)],
    ) -> bool {
        match self {
            Self::Compare {
                field,
                op,
                value: pv,
            } => crate::sql::lookup_join_field(
                left_tbl,
                left_alias,
                lf,
                right_tbl,
                right_alias,
                rf,
                field,
            )
            .map(|fv| eval_compare(fv, *op, pv))
            .unwrap_or(false),
            Self::And(children) => children
                .iter()
                .all(|c| c.matches_join(left_tbl, left_alias, lf, right_tbl, right_alias, rf)),
            Self::Or(children) => children
                .iter()
                .any(|c| c.matches_join(left_tbl, left_alias, lf, right_tbl, right_alias, rf)),
            Self::Not(inner) => {
                !inner.matches_join(left_tbl, left_alias, lf, right_tbl, right_alias, rf)
            }
            Self::Between { field, from, to } => crate::sql::lookup_join_field(
                left_tbl,
                left_alias,
                lf,
                right_tbl,
                right_alias,
                rf,
                field,
            )
            .map(|fv| eval_between(fv, from, to))
            .unwrap_or(false),
            Self::In { field, values } => crate::sql::lookup_join_field(
                left_tbl,
                left_alias,
                lf,
                right_tbl,
                right_alias,
                rf,
                field,
            )
            .map(|fv| values.iter().any(|v| fv.equals(v)))
            .unwrap_or(false),
            Self::RegexMatch { field, regex } => match (
                crate::sql::lookup_join_field(
                    left_tbl,
                    left_alias,
                    lf,
                    right_tbl,
                    right_alias,
                    rf,
                    field,
                ),
                regex,
            ) {
                (Some(FieldValue::Str(s)), Some(re)) => re.is_match(s),
                _ => false,
            },
            Self::True => true,
            Self::False | Self::MatchNone => false,
        }
    }
}

fn eval_compare(fv: &FieldValue, op: Op, pv: &FieldValue) -> bool {
    match fv.compare(pv) {
        Some(ord) => match op {
            Op::Eq => ord == Ordering::Equal,
            Op::NotEq => ord != Ordering::Equal,
            Op::Lt => ord == Ordering::Less,
            Op::Le => ord != Ordering::Greater,
            Op::Gt => ord == Ordering::Greater,
            Op::Ge => ord != Ordering::Less,
        },
        None => false,
    }
}

fn eval_between(fv: &FieldValue, from: &FieldValue, to: &FieldValue) -> bool {
    match (fv.compare(from), fv.compare(to)) {
        (Some(ord_from), Some(ord_to)) => ord_from != Ordering::Less && ord_to != Ordering::Greater,
        _ => false,
    }
}

pub fn like_to_regex(expr: &str, case_insensitive: bool) -> Result<regex::Regex, regex::Error> {
    let mut re_str = String::new();
    re_str.push('^');
    let mut chars = expr.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                if let Some(&next) = chars.peek() {
                    if next == '%' || next == '_' || next == '\\' {
                        re_str.push_str(&regex::escape(&next.to_string()));
                        chars.next();
                    } else {
                        re_str.push_str(&regex::escape("\\"));
                    }
                } else {
                    re_str.push_str(&regex::escape("\\"));
                }
            }
            '%' => {
                re_str.push_str(".*");
            }
            '_' => {
                re_str.push('.');
            }
            other => {
                re_str.push_str(&regex::escape(&other.to_string()));
            }
        }
    }
    re_str.push('$');

    regex::RegexBuilder::new(&re_str)
        .dot_matches_new_line(true)
        .case_insensitive(case_insensitive)
        .build()
}

pub fn compile_regex(user_regex: &str) -> Result<regex::Regex, regex::Error> {
    let anchored = format!("^(?:{})$", user_regex);
    regex::RegexBuilder::new(&anchored)
        .dot_matches_new_line(true)
        .build()
}

/// True if `value` (a serialized record) satisfies `predicate`. A field that is
/// absent, null, or not comparable to the predicate constant does not match.
pub fn eval(
    predicate: &Predicate,
    value: &[u8],
    schemas: &SchemaService,
    ex: &dyn FieldExtractor,
) -> bool {
    match predicate {
        Predicate::Compare {
            field,
            op,
            value: pv,
        } => {
            let fv = ex.extract(value, schemas, &crate::sql::bare_col(field));
            match fv.compare(pv) {
                Some(ord) => match op {
                    Op::Eq => ord == Ordering::Equal,
                    Op::NotEq => ord != Ordering::Equal,
                    Op::Lt => ord == Ordering::Less,
                    Op::Le => ord != Ordering::Greater,
                    Op::Gt => ord == Ordering::Greater,
                    Op::Ge => ord != Ordering::Less,
                },
                None => false,
            }
        }
        Predicate::And(children) => children.iter().all(|c| eval(c, value, schemas, ex)),
        Predicate::Or(children) => children.iter().any(|c| eval(c, value, schemas, ex)),
        Predicate::Not(inner) => !eval(inner, value, schemas, ex),
        Predicate::Between { field, from, to } => {
            let fv = ex.extract(value, schemas, &crate::sql::bare_col(field));
            match (fv.compare(from), fv.compare(to)) {
                (Some(ord_from), Some(ord_to)) => {
                    ord_from != Ordering::Less && ord_to != Ordering::Greater
                }
                _ => false,
            }
        }
        Predicate::In { field, values } => {
            let fv = ex.extract(value, schemas, &crate::sql::bare_col(field));
            values.iter().any(|v| fv.equals(v))
        }
        Predicate::Like { field, expr } => {
            let fv = ex.extract(value, schemas, &crate::sql::bare_col(field));
            if let FieldValue::Str(s) = fv {
                if let Some(re) = cached_regex(RegexKind::Like, expr) {
                    re.is_match(&s)
                } else {
                    false
                }
            } else {
                false
            }
        }
        Predicate::ILike { field, expr } => {
            let fv = ex.extract(value, schemas, &crate::sql::bare_col(field));
            if let FieldValue::Str(s) = fv {
                if let Some(re) = cached_regex(RegexKind::ILike, expr) {
                    re.is_match(&s)
                } else {
                    false
                }
            } else {
                false
            }
        }
        Predicate::Regex { field, regex } => {
            let fv = ex.extract(value, schemas, &crate::sql::bare_col(field));
            if let FieldValue::Str(s) = fv {
                if let Some(re) = cached_regex(RegexKind::Raw, regex) {
                    re.is_match(&s)
                } else {
                    false
                }
            } else {
                false
            }
        }
        Predicate::True => true,
        Predicate::False => false,
        Predicate::Sql(_) => false,
        Predicate::Paging { inner, .. } => {
            if let Some(inner_pred) = inner {
                eval(inner_pred, value, schemas, ex)
            } else {
                true
            }
        }
        Predicate::Partition { target, .. } => eval(target, value, schemas, ex),
        Predicate::MatchNone => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serialization::compact::CompactExtractor;
    use serialization::schema::{FieldDescriptor, Schema, INT32, STRING};
    use serialization::DATA_OFFSET;

    fn person_value() -> Vec<u8> {
        // Real Person{name:"alice", age:35} Compact payload.
        let payload: Vec<u8> = (0.."eac7fcf34f8f1c720000000d0000002300000005616c69636504".len())
            .step_by(2)
            .map(|i| {
                u8::from_str_radix(
                    &"eac7fcf34f8f1c720000000d0000002300000005616c69636504"[i..i + 2],
                    16,
                )
                .unwrap()
            })
            .collect();
        let mut v = vec![0u8; DATA_OFFSET];
        v.extend_from_slice(&payload);
        v
    }

    fn schemas() -> SchemaService {
        let s = SchemaService::new();
        s.put(Schema::new(
            "person".into(),
            vec![
                FieldDescriptor::new("name".into(), STRING),
                FieldDescriptor::new("age".into(), INT32),
            ],
        ));
        s
    }

    #[test]
    fn evaluates_compare_and_and_or() {
        let sc = schemas();
        let v = person_value();
        let ex = CompactExtractor;
        // age = 35
        let gt30 = Predicate::Compare {
            field: "age".into(),
            op: Op::Gt,
            value: serialization::compact::FieldValue::I32(30),
        };
        assert!(eval(&gt30, &v, &sc, &ex));
        let gt40 = Predicate::Compare {
            field: "age".into(),
            op: Op::Gt,
            value: serialization::compact::FieldValue::I32(40),
        };
        assert!(!eval(&gt40, &v, &sc, &ex));

        let name_alice = Predicate::Compare {
            field: "name".into(),
            op: Op::Eq,
            value: serialization::compact::FieldValue::Str("alice".into()),
        };
        assert!(eval(
            &Predicate::And(vec![gt30.clone(), name_alice.clone()]),
            &v,
            &sc,
            &ex
        ));
        assert!(!eval(
            &Predicate::And(vec![gt40.clone(), name_alice.clone()]),
            &v,
            &sc,
            &ex
        ));
        assert!(eval(&Predicate::Or(vec![gt40, name_alice]), &v, &sc, &ex));

        assert!(!eval(&Predicate::MatchNone, &v, &sc, &ex));
    }

    #[test]
    fn evaluates_new_predicates() {
        let sc = schemas();
        let v = person_value();
        let ex = CompactExtractor;

        // name != "bob" (should be true since name is "alice")
        let ne_bob = Predicate::Compare {
            field: "name".into(),
            op: Op::NotEq,
            value: FieldValue::Str("bob".into()),
        };
        assert!(eval(&ne_bob, &v, &sc, &ex));

        // name != "alice" (should be false)
        let ne_alice = Predicate::Compare {
            field: "name".into(),
            op: Op::NotEq,
            value: FieldValue::Str("alice".into()),
        };
        assert!(!eval(&ne_alice, &v, &sc, &ex));

        // not(age > 40) (should be true since age is 35)
        let gt40 = Predicate::Compare {
            field: "age".into(),
            op: Op::Gt,
            value: FieldValue::I32(40),
        };
        let not_gt40 = Predicate::Not(Box::new(gt40));
        assert!(eval(&not_gt40, &v, &sc, &ex));

        // age between 30 and 40 (true)
        let bet_30_40 = Predicate::Between {
            field: "age".into(),
            from: FieldValue::I32(30),
            to: FieldValue::I32(40),
        };
        assert!(eval(&bet_30_40, &v, &sc, &ex));

        // age between 10 and 20 (false)
        let bet_10_20 = Predicate::Between {
            field: "age".into(),
            from: FieldValue::I32(10),
            to: FieldValue::I32(20),
        };
        assert!(!eval(&bet_10_20, &v, &sc, &ex));

        // age in [30, 35, 40] (true)
        let in_list = Predicate::In {
            field: "age".into(),
            values: vec![
                FieldValue::I32(30),
                FieldValue::I32(35),
                FieldValue::I32(40),
            ],
        };
        assert!(eval(&in_list, &v, &sc, &ex));

        // age in [10, 20] (false)
        let not_in_list = Predicate::In {
            field: "age".into(),
            values: vec![FieldValue::I32(10), FieldValue::I32(20)],
        };
        assert!(!eval(&not_in_list, &v, &sc, &ex));

        // name like "al%ce" (true)
        let like_alice = Predicate::Like {
            field: "name".into(),
            expr: "al%ce".into(),
        };
        assert!(eval(&like_alice, &v, &sc, &ex));

        // name like "al_e" (false since "alice" has 5 characters)
        let like_alice_four_chars = Predicate::Like {
            field: "name".into(),
            expr: "al_e".into(),
        };
        assert!(!eval(&like_alice_four_chars, &v, &sc, &ex));

        // name like "AL%CE" (false due to case)
        let like_alice_case = Predicate::Like {
            field: "name".into(),
            expr: "AL%CE".into(),
        };
        assert!(!eval(&like_alice_case, &v, &sc, &ex));

        // name ilike "AL%CE" (true due to case-insensitivity)
        let ilike_alice = Predicate::ILike {
            field: "name".into(),
            expr: "AL%CE".into(),
        };
        assert!(eval(&ilike_alice, &v, &sc, &ex));

        // name regex "al.*ce" (true)
        let regex_alice = Predicate::Regex {
            field: "name".into(),
            regex: "al.*ce".into(),
        };
        assert!(eval(&regex_alice, &v, &sc, &ex));

        // name regex "bob" (false)
        let regex_bob = Predicate::Regex {
            field: "name".into(),
            regex: "bob".into(),
        };
        assert!(!eval(&regex_bob, &v, &sc, &ex));

        // True / False
        assert!(eval(&Predicate::True, &v, &sc, &ex));
        assert!(!eval(&Predicate::False, &v, &sc, &ex));
    }

    #[test]
    fn compiled_predicate_matches_like_ilike_regex_and_bad_regex() {
        let sc = schemas();
        let v = person_value();
        let ex = CompactExtractor;

        let p = Predicate::And(vec![
            Predicate::Like {
                field: "name".into(),
                expr: "al%".into(),
            },
            Predicate::ILike {
                field: "name".into(),
                expr: "ALICE".into(),
            },
            Predicate::Regex {
                field: "name".into(),
                regex: "a[a-z]+e".into(),
            },
        ]);
        let compiled = CompiledPredicate::compile(&p);
        assert!(compiled.matches(&v, &sc, &ex));

        let bad_re = CompiledPredicate::compile(&Predicate::Regex {
            field: "name".into(),
            regex: "[unclosed".into(),
        });
        assert!(!bad_re.matches(&v, &sc, &ex));
    }

    #[test]
    fn qualified_predicates_work_for_single_table_and_fields() {
        let sc = schemas();
        let v = person_value();
        let ex = CompactExtractor;

        let p = Predicate::And(vec![
            Predicate::Compare {
                field: "people.age".into(),
                op: Op::Gt,
                value: FieldValue::I32(30),
            },
            Predicate::Like {
                field: "people.name".into(),
                expr: "al%".into(),
            },
        ]);
        assert!(eval(&p, &v, &sc, &ex));
        assert!(CompiledPredicate::compile(&p).matches(&v, &sc, &ex));

        // matches_fields checks exact key first, then falls back to bare_col.
        let fields = vec![
            ("o.age".to_string(), FieldValue::I32(10)),
            ("u.age".to_string(), FieldValue::I32(40)),
            ("tier".to_string(), FieldValue::Str("gold".into())),
        ];
        let pred_o = CompiledPredicate::compile(&Predicate::Compare {
            field: "o.age".into(),
            op: Op::Gt,
            value: FieldValue::I32(30),
        });
        assert!(!pred_o.matches_fields(&fields));

        let pred_u = CompiledPredicate::compile(&Predicate::Compare {
            field: "u.age".into(),
            op: Op::Gt,
            value: FieldValue::I32(30),
        });
        assert!(pred_u.matches_fields(&fields));

        let pred_fallback = CompiledPredicate::compile(&Predicate::Compare {
            field: "users.tier".into(),
            op: Op::Eq,
            value: FieldValue::Str("gold".into()),
        });
        assert!(pred_fallback.matches_fields(&fields));
    }
}
