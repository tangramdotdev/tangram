use {
	crate::Payload,
	bytes::{Buf as _, BufMut as _, Bytes, BytesMut},
	futures::future::BoxFuture,
	std::{sync::Arc, time::Duration},
};

mod client;
mod server;
#[cfg(test)]
mod tests;

pub use self::{
	client::{Client, RequestOptions},
	server::{Reply, Server, Status},
};

/// Receives the events of a service's server and clients, which are awaited before the service continues.
pub trait Observer<Req>: Send + Sync + 'static {
	fn observe<'a>(&'a self, event: Event<'a, Req>) -> BoxFuture<'a, ()>;
}

/// An event of a service's server or clients.
pub enum Event<'a, Req> {
	/// A subscriber received the request. Other subscribers may still respond.
	Received { attempt: &'a str, id: &'a str },

	/// A server started a response before its final payload was ready.
	ResponseStarted {
		attempt: &'a str,
		id: &'a str,
		request: &'a Req,
	},

	/// A client established an attempt with a server, from a heartbeat response or from the start of a response.
	Attempt { attempt: &'a str, client: &'a str },

	/// The server received a client's cancellation of a request.
	Cancelled { attempt: &'a str, id: &'a str },

	/// The server responded to a client's heartbeat.
	HeartbeatResponded {
		attempt: &'a str,
		client: &'a str,
		id: &'a str,
	},

	/// A client sent a heartbeat.
	HeartbeatSent { client: &'a str, id: &'a str },

	/// A client sent a request, under its current attempt or, if it has none, under the attempt that the request establishes.
	RequestSent {
		attempt: Option<&'a str>,
		id: &'a str,
		request: &'a Req,
	},

	/// A client received the server's response to a request.
	Responded { attempt: &'a str, id: &'a str },

	/// The server received a client's acknowledgment of a response.
	ResponseAcknowledged { attempt: &'a str, id: &'a str },

	/// A client started. A client is identified by the subject that its responses are published to.
	Started { client: &'a str, subject: &'a str },
}

/// An observer that ignores every event.
pub struct Ignore;

#[derive(Clone, Debug)]
pub struct Options {
	/// How long an attempt lives without a heartbeat, and how long a completed request ID is retained.
	pub attempt_time_to_live: Duration,

	/// How often a client with pending requests sends a heartbeat.
	pub heartbeat_interval: Duration,

	/// How long a client without pending requests waits before it stops.
	pub idle_timeout: Duration,

	/// How long a client waits for a response to start before retrying.
	pub request_ack_timeout: Duration,

	/// The retry options for requests and responses.
	pub retry: tangram_futures::retry::Options,
}

#[derive(Clone, Debug)]
pub enum Error {
	/// The accepting server disappeared. The operation may have completed.
	OwnerLost,
	Closed,
	Messenger(Arc<crate::Error>),
	Options(&'static str),
	Stopped,
	Timeout,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Message {
	Ack {
		attempt: String,
		id: String,
	},
	Announce,
	Cancel {
		attempt: Option<String>,
		client: String,
		id: String,
	},
	Heartbeat {
		client: String,
		id: String,
	},
	HeartbeatResponse {
		attempt: String,
		id: String,
		time_to_live: Duration,
	},
	Request {
		attempt: Option<String>,
		client: String,
		id: String,
		request: Bytes,
	},
	RequestAck {
		attempt: String,
		id: String,
	},
	ResponseStart {
		attempt: String,
		id: String,
		time_to_live: Duration,
	},
	Response {
		attempt: String,
		id: String,
		response: Bytes,
	},
}

impl<Req> Observer<Req> for Ignore {
	fn observe<'a>(&'a self, _event: Event<'a, Req>) -> BoxFuture<'a, ()> {
		Box::pin(async {})
	}
}

impl Options {
	pub fn validate(&self) -> Result<(), Error> {
		if self.attempt_time_to_live.is_zero()
			|| self.heartbeat_interval.is_zero()
			|| self.request_ack_timeout.is_zero()
			|| self.retry.backoff.is_zero()
			|| self.retry.max_delay.is_zero()
		{
			return Err(Error::Options(
				"the attempt ttl, heartbeat interval, request ack timeout, retry backoff, and retry max delay must be greater than zero",
			));
		}
		Ok(())
	}

	fn publish_timeout(&self) -> Duration {
		std::cmp::min(self.heartbeat_interval, self.request_ack_timeout)
	}
}

impl Error {
	fn messenger(error: crate::Error) -> Self {
		Self::Messenger(Arc::new(error))
	}
}

impl Payload for Message {
	fn serialize(&self) -> Result<Bytes, crate::Error> {
		let mut bytes = BytesMut::new();
		match self {
			Self::Ack { attempt, id } => {
				bytes.put_u8(0);
				put_string(&mut bytes, attempt);
				put_string(&mut bytes, id);
			},
			Self::RequestAck { attempt, id } => {
				bytes.put_u8(8);
				put_string(&mut bytes, attempt);
				put_string(&mut bytes, id);
			},
			Self::Announce => {
				bytes.put_u8(1);
			},
			Self::Cancel {
				attempt,
				client,
				id,
			} => {
				bytes.put_u8(2);
				put_optional_string(&mut bytes, attempt.as_deref());
				put_string(&mut bytes, client);
				put_string(&mut bytes, id);
			},
			Self::Heartbeat { client, id } => {
				bytes.put_u8(3);
				put_string(&mut bytes, client);
				put_string(&mut bytes, id);
			},
			Self::HeartbeatResponse {
				attempt,
				id,
				time_to_live,
			} => {
				bytes.put_u8(4);
				put_string(&mut bytes, attempt);
				put_string(&mut bytes, id);
				bytes.put_u64(time_to_live.as_millis().try_into().unwrap_or(u64::MAX));
			},
			Self::Request {
				attempt,
				client,
				id,
				request,
			} => {
				bytes.put_u8(5);
				put_optional_string(&mut bytes, attempt.as_deref());
				put_string(&mut bytes, client);
				put_string(&mut bytes, id);
				bytes.put_slice(request);
			},
			Self::ResponseStart {
				attempt,
				id,
				time_to_live,
			} => {
				bytes.put_u8(6);
				put_string(&mut bytes, attempt);
				put_string(&mut bytes, id);
				bytes.put_u64(time_to_live.as_millis().try_into().unwrap_or(u64::MAX));
			},
			Self::Response {
				attempt,
				id,
				response,
			} => {
				bytes.put_u8(7);
				put_string(&mut bytes, attempt);
				put_string(&mut bytes, id);
				bytes.put_slice(response);
			},
		}
		Ok(bytes.freeze())
	}

	fn deserialize(mut bytes: Bytes) -> Result<Self, crate::Error> {
		let invalid = || crate::Error::deserialization("invalid service message");
		if bytes.is_empty() {
			return Err(invalid());
		}
		let kind = bytes.get_u8();
		let message = match kind {
			0 => {
				let attempt = get_string(&mut bytes)?;
				let id = get_string(&mut bytes)?;
				end(&bytes)?;
				Self::Ack { attempt, id }
			},
			8 => {
				let attempt = get_string(&mut bytes)?;
				let id = get_string(&mut bytes)?;
				end(&bytes)?;
				Self::RequestAck { attempt, id }
			},
			1 => {
				end(&bytes)?;
				Self::Announce
			},
			2 => {
				let attempt = get_optional_string(&mut bytes)?;
				let client = get_string(&mut bytes)?;
				let id = get_string(&mut bytes)?;
				end(&bytes)?;
				Self::Cancel {
					attempt,
					client,
					id,
				}
			},
			3 => {
				let client = get_string(&mut bytes)?;
				let id = get_string(&mut bytes)?;
				end(&bytes)?;
				Self::Heartbeat { client, id }
			},
			4 => {
				let attempt = get_string(&mut bytes)?;
				let id = get_string(&mut bytes)?;
				if bytes.remaining() != 8 {
					return Err(invalid());
				}
				let time_to_live = Duration::from_millis(bytes.get_u64());
				Self::HeartbeatResponse {
					attempt,
					id,
					time_to_live,
				}
			},
			5 => {
				let attempt = get_optional_string(&mut bytes)?;
				let client = get_string(&mut bytes)?;
				let id = get_string(&mut bytes)?;
				Self::Request {
					attempt,
					client,
					id,
					request: bytes,
				}
			},
			6 => {
				let attempt = get_string(&mut bytes)?;
				let id = get_string(&mut bytes)?;
				if bytes.remaining() != 8 {
					return Err(invalid());
				}
				let time_to_live = Duration::from_millis(bytes.get_u64());
				Self::ResponseStart {
					attempt,
					id,
					time_to_live,
				}
			},
			7 => {
				let attempt = get_string(&mut bytes)?;
				let id = get_string(&mut bytes)?;
				Self::Response {
					attempt,
					id,
					response: bytes,
				}
			},
			_ => return Err(invalid()),
		};
		Ok(message)
	}
}

impl std::fmt::Display for Error {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::OwnerLost => write!(f, "the accepting server disappeared"),
			Self::Closed => write!(f, "the service closed"),
			Self::Messenger(_) => write!(f, "the service messenger failed"),
			Self::Options(message) => write!(f, "invalid service options: {message}"),
			Self::Stopped => write!(f, "the service stopped"),
			Self::Timeout => write!(f, "the service timed out"),
		}
	}
}

impl std::error::Error for Error {
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Messenger(error) => Some(error.as_ref()),
			Self::OwnerLost | Self::Closed | Self::Options(_) | Self::Stopped | Self::Timeout => {
				None
			},
		}
	}
}

/// Generate a random ID for a client, a request, or an attempt.
fn id() -> String {
	const ENCODING: data_encoding::Encoding = data_encoding_macro::new_encoding! {
		symbols: "0123456789abcdefghjkmnpqrstvwxyz",
	};
	ENCODING.encode(uuid::Uuid::now_v7().as_bytes())
}

fn announce_subject(subject: &str) -> String {
	format!("{subject}.announce")
}

/// The subject that the responses to one client of a pool are published to, which identifies the client.
fn client_subject(subject: &str, pool: &str, client: &str) -> String {
	format!("{subject}.{pool}.{client}")
}

/// The subject that a pool subscribes to once for the responses to all of its clients.
fn pool_subject(subject: &str, pool: &str) -> String {
	format!("{subject}.{pool}.*")
}

fn server_subject(subject: &str) -> String {
	format!("{subject}.server")
}

fn put_string(bytes: &mut BytesMut, value: &str) {
	bytes.put_u32(value.len().try_into().unwrap());
	bytes.put_slice(value.as_bytes());
}

fn put_optional_string(bytes: &mut BytesMut, value: Option<&str>) {
	match value {
		Some(value) => {
			bytes.put_u8(1);
			put_string(bytes, value);
		},
		None => {
			bytes.put_u8(0);
		},
	}
}

fn end(bytes: &Bytes) -> Result<(), crate::Error> {
	if !bytes.is_empty() {
		return Err(crate::Error::deserialization("invalid service message"));
	}
	Ok(())
}

fn get_string(bytes: &mut Bytes) -> Result<String, crate::Error> {
	let invalid = || crate::Error::deserialization("invalid service message");
	if bytes.remaining() < 4 {
		return Err(invalid());
	}
	let length = usize::try_from(bytes.get_u32()).map_err(|_| invalid())?;
	if bytes.remaining() < length {
		return Err(invalid());
	}
	let value = bytes.split_to(length);
	String::from_utf8(value.to_vec()).map_err(|_| invalid())
}

fn get_optional_string(bytes: &mut Bytes) -> Result<Option<String>, crate::Error> {
	let invalid = || crate::Error::deserialization("invalid service message");
	if bytes.remaining() < 1 {
		return Err(invalid());
	}
	match bytes.get_u8() {
		0 => Ok(None),
		1 => get_string(bytes).map(Some),
		_ => Err(invalid()),
	}
}
