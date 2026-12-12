use json_syntax::{JsonParse, JsonValue};

use crate::{
    Error, MAX_JSON, Operation, Result,
    pb::{self, operation_result::Outcome},
};

pub fn check_json(raw: &[u8]) -> Result<()> {
    let text = std::str::from_utf8(raw).map_err(|_| Error::InvalidArgument)?;
    let (value, _) = JsonValue::parse_str(text).map_err(|_| Error::InvalidArgument)?;
    // Walk iteratively. Repeated keys are ambiguous even if the values match.
    let mut stack = vec![value];
    let mut duplicate = false;
    while let Some(node) = stack.pop() {
        match node {
            JsonValue::Array(items) => stack.extend(items),
            JsonValue::Object(map) => {
                duplicate |= map.iter().any(|(key, _)| map.get_unique(key).is_err());
                stack.extend(map.into_iter().map(|(_, value)| value));
            }
            _ => {}
        }
    }
    if duplicate {
        return Err(Error::InvalidArgument);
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
