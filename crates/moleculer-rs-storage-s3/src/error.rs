use aws_sdk_s3::{
    config::http::HttpResponse,
    error::{DisplayErrorContext, ProvideErrorMetadata, SdkError},
};
use moleculer_rs_core::Error;
use moleculer_rs_storage::{not_found, storage_error, unavailable};

/// Makes the error of a call into the error of the storage: a missing object is a 404; a
/// connection that fails, a time-out and a 5xx or 429 answer can be tried again; the rest cannot.
pub(crate) fn map<E>(err: SdkError<E, HttpResponse>, key: &str) -> Error
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    let message = format!("{}", DisplayErrorContext(&err));
    match &err {
        SdkError::ServiceError(service) => {
            let code = service.err().code().unwrap_or_default();
            let status = service.raw().status().as_u16();
            if code == "NoSuchBucket" {
                // A wrong bucket name is a mistake of the setup, not a missing object. The answer
                // to a `HEAD` has no code, so `head` cannot tell.
                storage_error(message)
            } else if status == 404 || matches!(code, "NoSuchKey" | "NotFound" | "NoSuchUpload") {
                not_found(key)
            } else if status >= 500 || status == 429 {
                unavailable(message)
            } else {
                storage_error(message)
            }
        }
        SdkError::ConstructionFailure(_) => storage_error(message),
        _ => unavailable(message),
    }
}
