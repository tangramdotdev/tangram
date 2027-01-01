use super::Response;
use tangram_client::prelude::*;
#[test]
fn responses_carry_outputs_and_errors() {
	let response = Response::new("1".to_owned(), Ok(2u64));
	assert_eq!(response.output, Some(2));
	assert!(response.error.is_none());
	let source = tg::error!("inner");
	let error = tg::error!(!source, "outer");
	let response = Response::<u64>::new("1".to_owned(), Err(error));
	assert!(response.output.is_none());
	let Some(tg::Either::Left(data)) = response.error else {
		panic!("expected the error data");
	};
	assert_eq!(data.message.as_deref(), Some("outer"));
	assert!(data.source.is_some());
}
