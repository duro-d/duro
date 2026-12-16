use json_syntax::{JsonParse, JsonValue};
use num_bigint::BigInt;

use crate::Operation;

/// Keep original bytes for persistence. Compare validated input with explicit
/// decimal exponents, without f64 or expansion of e.g. 1e999999999.
fn decimal(s: &str) -> (String, BigInt) {
    let (mantissa, exponent) = s.split_once(['e', 'E']).unwrap_or((s, "0"));
    let fraction = mantissa.split_once('.').map_or(0, |(_, rest)| rest.len());
    let digits = mantissa.trim_start_matches('-').replace('.', "");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return (String::new(), 0.into());
    }
    let trimmed = digits.trim_end_matches('0');
    let sign = if mantissa.starts_with('-') { "-" } else { "" };
    let power = exponent
        .parse::<BigInt>()
        .expect("validated decimal exponent")
        + BigInt::from(digits.len() - trimmed.len())
        - BigInt::from(fraction);
    (format!("{sign}{trimmed}"), power)
}

// A mismatch close to the root can leave thousands of nested children.
// Consume those iteratively as well, including siblings still on the stack.
fn discard(value: JsonValue) {
    let mut stack = vec![value];
    while let Some(value) = stack.pop() {
        match value {
            JsonValue::Array(items) => stack.extend(items),
            JsonValue::Object(map) => stack.extend(map.into_iter().map(|(_, v)| v)),
            _ => {}
        }
    }
}

fn equal_json(a: &[u8], b: &[u8]) -> bool {
    if a == b {
        return true;
    }
    let parse = |bytes: &[u8]| {
        JsonValue::parse_str(std::str::from_utf8(bytes).unwrap())
            .unwrap()
            .0
    };
    let mut stack = vec![(parse(a), parse(b))];
    let mut equal = true;
    while let Some((a, b)) = stack.pop() {
        match (a, b) {
            (JsonValue::Number(x), JsonValue::Number(y))
                if decimal(x.as_str()) == decimal(y.as_str()) => {}
            (JsonValue::Array(x), JsonValue::Array(y)) if x.len() == y.len() => {
                stack.extend(x.into_iter().zip(y))
            }
            (JsonValue::Object(x), JsonValue::Object(y)) if x.len() == y.len() => {
                for ((k, a), (l, b)) in x.into_iter_sorted().zip(y.into_iter_sorted()) {
                    equal &= k == l;
                    stack.push((a, b));
                }
            }
            (JsonValue::String(x), JsonValue::String(y)) if x == y => {}
            (JsonValue::Boolean(x), JsonValue::Boolean(y)) if x == y => {}
            (JsonValue::Null, JsonValue::Null) => {}
            (x, y) => {
                equal = false;
                discard(x);
                discard(y);
            }
        }
    }
    equal
}

pub(super) fn same(a: &Operation, b: &Operation) -> bool {
    let parameters = match (a, b) {
        (Operation::Create(a), Operation::Create(b)) => {
            a.r#type == b.r#type && a.version == b.version
        }
        (Operation::Invoke(a), Operation::Invoke(b)) => a.method == b.method,
        _ => false,
    };
    parameters
        && a.ids() == b.ids()
        && match (a.argument(), b.argument()) {
            (Some(a), Some(b)) => equal_json(&a.utf8, &b.utf8),
            _ => false,
        }
}

#[test]
fn structural_and_decimal_equality() {
    assert!(equal_json(
        br#"{"x":[1.25, null],"y":-0}"#,
        br#"{"y":0.0,"x":[125e-2,null]}"#
    ));
    assert!(equal_json(
        b"123e99999999999999999999999",
        b"1.23e+100000000000000000000001"
    ));
    assert!(!equal_json(b"9007199254740992", b"9007199254740993"));
    assert!(!equal_json(b"[1,2]", b"[2,1]"));
}

#[test]
fn deeply_nested_parameters_can_be_compared_without_native_recursion() {
    let a = format!("{}1{}", "[".repeat(32_000), "]".repeat(32_000));
    let b = format!("{}1.0{}", "[".repeat(32_000), "]".repeat(32_000));
    assert!(equal_json(a.as_bytes(), b.as_bytes()));
    assert!(!equal_json(a.as_bytes(), b"true"));
    let mismatch = format!(r#"{{"left":{a}}}"#);
    assert!(!equal_json(mismatch.as_bytes(), br#"{"right": 2}"#));
}

#[test]
fn shared_json_contract_examples() {
    let source = include_str!("../../../../api/jsonvalue/testdata/contract.json");
    let cases: Vec<serde_json::Value> = serde_json::from_str(source).unwrap();
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let left = case["left"].as_str().map(str::as_bytes);
        let right = case["right"].as_str().map(str::as_bytes);
        let valid =
            |value: Option<&[u8]>| value.is_none_or(|value| crate::check_json(value).is_ok());
        let left_valid = valid(left);
        let right_valid = valid(right);
        assert_eq!(left_valid, case["left_valid"].as_bool().unwrap(), "{name}");
        assert_eq!(
            right_valid,
            case["right_valid"].as_bool().unwrap(),
            "{name}"
        );

        let equal = match (left, right) {
            (Some(left), Some(right)) if left_valid && right_valid => equal_json(left, right),
            (None, None) => true,
            _ => false,
        };
        assert_eq!(equal, case["equal"].as_bool().unwrap(), "{name}");
    }
}
