use {std::path::PathBuf, tangram_client::prelude::*};

#[cfg(any(feature = "quickjs", feature = "v8"))]
mod encoding;
mod host;
mod http2;
#[cfg(any(feature = "quickjs", feature = "v8"))]
mod module;

pub mod inspect;
#[cfg(feature = "quickjs")]
pub mod quickjs;
pub mod repl;
#[cfg(feature = "v8")]
pub mod v8;

pub struct Arg {
	pub args: tg::value::data::Array,
	pub cwd: PathBuf,
	pub env: tg::value::data::Map,
	pub export: Option<String>,
	pub http: tg::Http,
	pub inspect: Option<self::inspect::Options>,
	pub instance: tg::instance::dynamic::Instance,
	pub main_runtime_handle: tokio::runtime::Handle,
	pub module: tg::module::Data,
	pub repl: Option<self::repl::Receiver>,
}

#[derive(deser::Serialize)]
pub struct MagicOutput {
	pub export: Option<String>,
	pub module: tg::module::Data,
}

#[derive(Clone, Debug)]
pub struct Outcome {
	pub checksum: Option<tg::Checksum>,
	pub error: Option<tg::Error>,
	pub exit: u8,
	pub output: Option<tg::Value>,
}

fn unresolved_promise_error() -> tg::Error {
	tg::error!("the JavaScript runtime became idle while the result promise was pending")
}
