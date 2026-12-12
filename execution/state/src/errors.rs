use prost::Message;
use prost_types::Any;
use tonic::{Code, Status};

use crate::{Error, pb::ErrorDetail};

const DETAIL: &str = "type.googleapis.com/duro.v1.ErrorDetail";

fn grpc(error: Error) -> Code {
    match error {
        Error::InvalidArgument => Code::InvalidArgument,
        Error::Unauthorized => Code::Unauthenticated,
        Error::NotFound => Code::NotFound,
        Error::ObjectAlreadyExists | Error::CodeVersionConflict | Error::RequestIdConflict => {
            Code::AlreadyExists
        }
        Error::LimitExceeded | Error::Overloaded => Code::ResourceExhausted,
        Error::StaleOwner | Error::StaleController => Code::FailedPrecondition,
        Error::Unavailable => Code::Unavailable,
        Error::ExecutionTimeout => Code::DeadlineExceeded,
        Error::InternalError | Error::Unspecified => Code::Internal,
    }
}

/// Do not expose a JavaScript exception, payload or storage error to the wire.
pub fn status(error: Error) -> Status {
    let code = grpc(error);
    let name = error.as_str_name();
    let value = ErrorDetail { code: error as i32 }.encode_to_vec();
    let rpc = tonic_types::Status {
        code: code as i32,
        message: name.into(),
        details: vec![Any {
            type_url: DETAIL.into(),
            value,
        }],
    };
    Status::with_details(code, name, rpc.encode_to_vec().into())
}

pub fn classify(status: &Status) -> Error {
    // In particular a transport deadline alone does not confirm a JS timeout.
    let Ok(rpc) = tonic_types::Status::decode(status.details()) else {
        return Error::Unavailable;
    };
    if rpc.code != status.code() as i32 {
        return Error::Unavailable;
    }
    rpc.details
        .iter()
        .find(|detail| detail.type_url == DETAIL)
        .and_then(|detail| ErrorDetail::decode(detail.value.as_slice()).ok())
        .and_then(|detail| Error::try_from(detail.code).ok())
        .filter(|error| *error != Error::Unspecified && grpc(*error) == status.code())
        .unwrap_or(Error::Unavailable)
}

#[test]
fn typed_errors_require_matching_transport_status() {
    for number in 1..=13 {
        let error = Error::try_from(number).unwrap();
        assert_eq!(classify(&status(error)), error);
    }
    let raw = status(Error::StaleOwner);
    assert_eq!(
        classify(&Status::with_details(
            Code::Internal,
            "",
            raw.details().to_vec().into()
        )),
        Error::Unavailable
    );
    assert_eq!(
        classify(&Status::deadline_exceeded("lost reply")),
        Error::Unavailable
    );
}
