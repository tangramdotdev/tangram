use {
	crate::prelude::*,
	futures::{FutureExt as _, StreamExt as _, future::BoxFuture, stream::BoxStream},
	std::ops::ControlFlow,
	tangram_http::request::builder::Ext as _,
	tangram_uri::Uri,
};

pub const TANGRAM_CONTENT_TYPE: &str = "application/vnd.tangram.sandbox-wait";

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Arg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub enum Event {
	#[tangram_serialize(id = 0)]
	End,

	#[tangram_serialize(id = 1)]
	Outcome(tg::sandbox::outcome::Data),
}

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub location: Option<tg::location::Arg>,
}

impl tg::Sandbox {
	pub async fn wait(
		&self,
		options: tg::sandbox::wait::Options,
	) -> tg::Result<tg::sandbox::Outcome> {
		let instance = tg::instance()?;
		self.wait_with_instance(instance, options).await
	}

	pub async fn wait_with_instance<I>(
		&self,
		instance: &I,
		options: tg::sandbox::wait::Options,
	) -> tg::Result<tg::sandbox::Outcome>
	where
		I: tg::Instance,
	{
		let arg = tg::sandbox::wait::Arg {
			location: options.location.or_else(|| self.location()),
		};
		let id = self.id();
		let data = loop {
			let future = instance.wait_sandbox_future(id, arg.clone()).await?;
			if let Some(data) = future.await? {
				break data;
			}
		};
		let outcome = data.try_into()?;
		self.detach();

		Ok(outcome)
	}
}

impl tg::Session {
	pub async fn try_wait_sandbox_future(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::wait::Arg,
	) -> tg::Result<Option<BoxFuture<'static, tg::Result<Option<tg::sandbox::outcome::Data>>>>>
	{
		// Send the request.
		let Some(stream) = self.try_wait_sandbox_stream(id, &arg).await? else {
			return Ok(None);
		};

		// Read the events until the end event, and send the request again with backoff when the connection closes unexpectedly or the stream ends before it, which is safe because a wait may be repeated.
		let session = self.clone();
		let id = id.clone();
		let future = async move {
			let mut stream = stream;
			let mut retries = tangram_futures::retry::Retries::new(session.arg().stream_retry);
			loop {
				let mut outcome = None;
				let error = loop {
					match stream.next().await {
						Some(Ok(ControlFlow::Break(Event::End))) => return Ok(outcome),
						Some(Ok(ControlFlow::Break(Event::Outcome(data)))) => {
							outcome = Some(data);
						},
						Some(Ok(ControlFlow::Continue(error))) => break error,
						Some(Err(error)) => return Err(error),
						None => {
							break tg::error!("the sandbox wait stream ended before its end event");
						},
					}
				};
				retries
					.wait(error)
					.await
					.map_err(crate::http::interrupted)?;
				stream = session
					.try_wait_sandbox_stream(&id, &arg)
					.await?
					.ok_or_else(|| {
						tg::error!("failed to find the sandbox, or to prove permission to it")
					})?;
			}
		};

		Ok(Some(future.boxed()))
	}

	async fn try_wait_sandbox_stream(
		&self,
		id: &tg::sandbox::Id,
		arg: &tg::sandbox::wait::Arg,
	) -> tg::Result<Option<BoxStream<'static, tg::Result<ControlFlow<Event, tg::Error>>>>> {
		// Repeat the wait safely even if the server handled the previous request.
		let path = format!("/sandboxes/{id}/wait");
		let uri = Uri::builder().path(&path).build().unwrap();
		let request = http::request::Builder::default()
			.method(http::Method::POST)
			.uri(uri)
			.header(http::header::ACCEPT, TANGRAM_CONTENT_TYPE)
			.arg(arg, tangram_http::body::Empty::new())
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send_idempotent(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;

		// Read the response.
		if response.status() == http::StatusCode::NOT_FOUND {
			return Ok(None);
		}
		if !response.status().is_success() {
			return Err(crate::http::response_error(response).await);
		}
		let stream = self.response_stream(response, TANGRAM_CONTENT_TYPE)?;

		Ok(Some(stream))
	}
}

impl TryFrom<Event> for tangram_http::sse::Event {
	type Error = tg::Error;

	fn try_from(value: Event) -> Result<Self, Self::Error> {
		let event = match value {
			Event::End => Self::new(Some("end"), String::new()),
			Event::Outcome(outcome) => Self::with_json(Some("outcome"), &outcome)?,
		};
		Ok(event)
	}
}

impl TryFrom<tangram_http::sse::Event> for Event {
	type Error = tg::Error;

	fn try_from(value: tangram_http::sse::Event) -> tg::Result<Self> {
		match value.name() {
			Some("end") => Ok(Self::End),
			Some("outcome") => Ok(Self::Outcome(value.json()?)),
			Some("error") => Err(tg::Error::try_from(value)?),
			value => Err(tg::error!(?value, "invalid event")),
		}
	}
}
