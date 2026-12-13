use std::collections::HashSet;

use serde_json::{Deserializer, value::RawValue};

use crate::{
    Error, MAX_JSON, Operation, Result,
    pb::{self, operation_result::Outcome},
};

pub fn check_json(raw: &[u8]) -> Result<()> {
    let text = std::str::from_utf8(raw).map_err(|_| Error::InvalidArgument)?;
    // RawValue validates the whole grammar iteratively, without rounding
    // numbers or building a recursive value that can overflow on error/drop.
    let json: &RawValue = serde_json::from_str(text).map_err(|_| Error::InvalidArgument)?;
    let mut input = json.get();
    let mut objects = Vec::new();
    // Only strings and object boundaries need a second pass. Decode each
    // string with serde_json, so escaped quotes/braces never alter the stack
    // and equivalent escaped keys collide. Also reject unpaired surrogates.
    while let Some(pos) = input.find(['{', '}', '"']) {
        let start = &input[pos..];
        input = &start[1..];
        match start.as_bytes()[0] {
            b'{' => objects.push(HashSet::new()),
            b'}' => {
                objects.pop().ok_or(Error::InvalidArgument)?;
            }
            _ => {
                let mut stream = Deserializer::from_str(start).into_iter::<String>();
                let value = stream
                    .next()
                    .and_then(|v| v.ok())
                    .ok_or(Error::InvalidArgument)?;
                input = start[stream.byte_offset()..].trim_ascii_start();
                if input.starts_with(':')
                    && !objects
                        .last_mut()
                        .ok_or(Error::InvalidArgument)?
                        .insert(value)
                {
                    return Err(Error::InvalidArgument);
                }
            }
        }
    }
    Ok(())
}

pub fn check_outcome(out: &pb::OperationResult) -> Result<()> {
    match out.outcome.as_ref().ok_or(Error::InvalidArgument)? {
        Outcome::Result(v) if v.utf8.len() <= MAX_JSON => check_json(&v.utf8),
        Outcome::DomainRejection(msg) if msg.len() <= MAX_JSON => Ok(()),
        _ => Err(Error::LimitExceeded),
    }
}

impl Operation {
    pub fn ids(&self) -> (&str, &str) {
        match self {
            Self::Create(c) => (&c.object_id, &c.request_id),
            Self::Invoke(i) => (&i.object_id, &i.request_id),
        }
    }

    pub fn argument(&self) -> Option<&pb::JsonValue> {
        match self {
            Self::Create(c) => c.input.as_ref(),
            Self::Invoke(i) => i.argument.as_ref(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        let (id, request_id) = self.ids();
        let data = &self.argument().ok_or(Error::InvalidArgument)?.utf8;
        let extra = match self {
            Self::Create(c) if !c.r#type.is_empty() && !c.version.is_empty() => {
                c.r#type.len() + c.version.len()
            }
            Self::Invoke(i) if !i.method.is_empty() => i.method.len(),
            _ => return Err(Error::InvalidArgument),
        };
        if id.is_empty() || request_id.is_empty() {
            return Err(Error::InvalidArgument);
        }
        if id.len() + request_id.len() + extra + data.len() > MAX_JSON {
            return Err(Error::LimitExceeded);
        }
        check_json(data)
    }
}

impl From<Operation> for pb::LookupOperationRequest {
    fn from(operation: Operation) -> Self {
        Self {
            operation: Some(operation),
        }
    }
}

#[test]
fn json_is_not_coerced_to_a_number_or_a_map() {
    for valid in [
        "null",
        "1e99999999999",
        "9007199254740993",
        r#"{"a":[1,2],"b":true}"#,
    ] {
        assert_eq!(check_json(valid.as_bytes()), Ok(()));
    }
    for invalid in [r#"{"x":[{"a":1,"\u0061":2}]}"#, "", "null true", "{", "NaN"] {
        assert_eq!(check_json(invalid.as_bytes()), Err(Error::InvalidArgument));
    }
}

#[test]
fn malformed_deep_parameters_return_an_error() {
    let value = format!("{}1{}", "[".repeat(32_000), "]".repeat(32_000));
    assert_eq!(check_json(value.as_bytes()), Ok(()));
    for raw in [format!("{value}x"), format!(r#"[{value},"\uD800"]"#)] {
        assert_eq!(check_json(raw.as_bytes()), Err(Error::InvalidArgument));
    }
}

#[test]
fn string_boundaries_and_keys_are_checked_per_object() {
    for s in [
        r#"{"\"{":"\uD834\uDD1E","a":{"a":[{"a":1}, {"a":2}]}}"#,
        r#"{"\\u0061":null,"a":"\"}]:{\""}"#,
        r#"[123e10000000000, {"": null}, "{}"]"#,
    ] {
        assert_eq!(check_json(s.as_bytes()), Ok(()), "{s}");
    }
    for s in [
        r#"{"k":[],"k" :true}"#,
        r#"{"𝄞":"ok","\uD834\uDD1E":0}"#,
        r#"{"a":[null,{"k":true, "k" :false}]}"#,
        r#""\uD834""#,
        r#"{"\uDD1E":123}"#,
        "[1,]",
        "[1} ",
        "true false",
    ] {
        assert_eq!(check_json(s.as_bytes()), Err(Error::InvalidArgument), "{s}");
    }
}
