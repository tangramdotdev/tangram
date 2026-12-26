use {
	crate::prelude::*,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
};

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct Arg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub owner: Option<tg::principal::Selector>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
pub struct Output {
	pub data: tg::runner::Data,

	pub token: tg::token::create::Output,
}

impl tg::Session {
	pub async fn create_runner(
		&self,
		arg: tg::runner::create::Arg,
	) -> tg::Result<tg::runner::create::Output> {
		let request = http::request::Builder::default()
			.method(http::Method::POST)
			.uri("/runners")
			.header(http::header::ACCEPT, mime::APPLICATION_JSON.to_string())
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.json(arg)
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send_with_retry(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			let status = response.status();
			let error = response
				.json::<tg::Error>()
				.await
				.map_err(|error| tg::error!(!error, "failed to deserialize the error response"))?;
			return Err(tg::error!(!error, %status, "the request failed"));
		}
		let output = response
			.json()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the response"))?;

		Ok(output)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn debug_omits_the_token_string() {
		let id = tg::runner::Id::new();
		let output = Output {
			data: tg::runner::Data {
				created_at: 0,
				id: id.clone(),
				owner: None,
			},
			token: tg::token::create::Output {
				data: tg::token::Data {
					created_at: 0,
					id: tg::token::Id::new(),
					principal: tg::Principal::Runner(id),
				},
				string: "test-token".into(),
			},
		};
		let debug = format!("{output:?}");
		assert!(debug.contains(&output.token.data.id.to_string()));
		assert!(!debug.contains(&output.token.string));
		assert_eq!(
			serde_json::to_value(&output).unwrap()["token"]["string"],
			output.token.string
		);
	}
}
