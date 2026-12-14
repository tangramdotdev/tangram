use {std::path::PathBuf, tangram_client::prelude::*, usage_rs as usage};

#[cfg(any(target_os = "linux", test))]
#[derive(usage::Cli)]
#[usage(unknown_flags = "error")]
pub(crate) struct Parser {
	#[usage(flatten)]
	pub(crate) args: Args,
}

#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(long, default = "builtin", value_parser = crate::parse_backend)]
	pub backend: tangram_sandbox::Kind,

	/// Run the sandbox server in a forked process instead of executing it.
	#[cfg(target_os = "linux")]
	#[usage(long)]
	pub in_process: bool,

	#[usage(flatten)]
	pub options: Options,
}

#[derive(Clone, Debug, usage::Args)]
pub struct Options {
	#[usage(long)]
	pub http2_connection_window_size: Option<u32>,

	#[usage(long)]
	pub http2_max_concurrent_reset_streams: Option<usize>,

	#[usage(long)]
	pub http2_max_concurrent_streams: Option<u32>,

	#[usage(long)]
	pub http2_stream_window_size: Option<u32>,

	#[usage(long = "library-path")]
	pub library_paths: Vec<PathBuf>,

	#[usage(long)]
	pub listen: bool,

	#[usage(long, hide)]
	pub namespaces: Option<PathBuf>,

	#[usage(long)]
	pub output_path: Option<PathBuf>,

	#[usage(long)]
	pub tangram_path: Option<PathBuf>,

	#[usage(long)]
	pub url: Option<tangram_uri::Uri>,
}

pub fn run(args: Args) -> tg::Result<std::process::ExitCode> {
	#[cfg(target_os = "linux")]
	if args.in_process {
		let arg = args.arg()?;
		return tangram_sandbox::init::run_in_process(&arg);
	}
	let arg = args.arg()?;
	tangram_sandbox::init::run(&arg)
}

impl Args {
	pub(crate) fn arg(self) -> tg::Result<tangram_sandbox::init::Arg> {
		let arg = match self.backend {
			#[cfg(target_os = "linux")]
			tangram_sandbox::Kind::Builtin
			| tangram_sandbox::Kind::Bubblewrap
			| tangram_sandbox::Kind::Gvisor => {
				let serve = self.options.serve()?;
				match self.backend {
					tangram_sandbox::Kind::Builtin => {
						tangram_sandbox::init::Arg::Builtin(tangram_sandbox::builtin::init::Arg {
							serve,
						})
					},
					tangram_sandbox::Kind::Bubblewrap => tangram_sandbox::init::Arg::Bubblewrap(
						tangram_sandbox::bubblewrap::init::Arg { serve },
					),
					tangram_sandbox::Kind::Gvisor => {
						tangram_sandbox::init::Arg::Gvisor(tangram_sandbox::gvisor::init::Arg {
							serve,
						})
					},
					_ => unreachable!(),
				}
			},

			#[cfg(target_os = "linux")]
			tangram_sandbox::Kind::CloudHypervisor => tangram_sandbox::init::Arg::CloudHypervisor(
				tangram_sandbox::cloud_hypervisor::init::Arg,
			),

			#[cfg(target_os = "macos")]
			tangram_sandbox::Kind::Seatbelt => {
				tangram_sandbox::init::Arg::Seatbelt(tangram_sandbox::seatbelt::init::Arg {
					serve: self.options.serve()?,
				})
			},

			#[cfg(target_os = "linux")]
			tangram_sandbox::Kind::Seatbelt => {
				return Err(tg::error!("the seatbelt backend requires macos"));
			},

			#[cfg(target_os = "macos")]
			_ => return Err(tg::error!("the selected backend requires linux")),
		};

		Ok(arg)
	}
}

impl Options {
	fn serve(self) -> tg::Result<tangram_sandbox::serve::Arg> {
		// Resolve the HTTP/2 settings.
		let mut http2 = tangram_http::http2::Config::default();
		if let Some(value) = self.http2_connection_window_size {
			http2.connection_window_size = value;
		}
		if let Some(value) = self.http2_max_concurrent_reset_streams {
			http2.max_concurrent_reset_streams = value;
		}
		if let Some(value) = self.http2_max_concurrent_streams {
			http2.max_concurrent_streams = Some(value);
		}
		if let Some(value) = self.http2_stream_window_size {
			http2.stream_window_size = value;
		}

		// Create the server configuration.
		let output_path = self
			.output_path
			.ok_or_else(|| tg::error!("the sandbox output path is required"))?;
		let tangram_path = self
			.tangram_path
			.ok_or_else(|| tg::error!("the tangram executable path is required"))?;
		let url = self
			.url
			.ok_or_else(|| tg::error!("the sandbox URL is required"))?;
		let arg = tangram_sandbox::serve::Arg {
			http2,
			library_paths: self.library_paths,
			listen: self.listen,
			namespaces: self.namespaces,
			output_path,
			tangram_path,
			url,
		};

		Ok(arg)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn listen_rejects_attached_values() {
		let args = Parser::parse_from(&["--listen"].map(std::ffi::OsStr::new))
			.unwrap()
			.args;
		assert!(args.options.listen);
		assert!(Parser::parse_from(&["--listen=false"].map(std::ffi::OsStr::new)).is_err());
	}

	#[cfg(target_os = "linux")]
	#[test]
	fn cloud_hypervisor_init_reads_its_guest_configuration() {
		let args = Parser::try_parse_from(
			&["test", "--backend", "cloud-hypervisor"].map(std::ffi::OsStr::new),
		)
		.unwrap()
		.args;
		assert!(matches!(
			args.arg().unwrap(),
			tangram_sandbox::init::Arg::CloudHypervisor(_)
		));
	}

	#[cfg(target_os = "linux")]
	#[test]
	fn linux_init_dispatch_preserves_the_server_settings() {
		for backend in ["builtin", "bubblewrap", "gvisor"] {
			// Parse the backend init configuration.
			let args = Parser::try_parse_from(
				&[
					"test",
					"--backend",
					backend,
					"--namespaces",
					"/namespaces.sock",
					"--output-path",
					"/output",
					"--tangram-path",
					"/tangram",
					"--url",
					"http+stdio://localhost",
					"--http2-connection-window-size",
					"1234",
					"--http2-max-concurrent-reset-streams",
					"5",
					"--http2-max-concurrent-streams",
					"6",
					"--http2-stream-window-size",
					"7890",
				]
				.map(std::ffi::OsStr::new),
			)
			.unwrap()
			.args;

			// Resolve the backend init configuration.
			let (kind, serve) = match args.arg().unwrap() {
				tangram_sandbox::init::Arg::Builtin(arg) => ("builtin", arg.serve),
				tangram_sandbox::init::Arg::Bubblewrap(arg) => ("bubblewrap", arg.serve),
				tangram_sandbox::init::Arg::CloudHypervisor(_) => {
					panic!("expected a Linux init configuration")
				},
				tangram_sandbox::init::Arg::Gvisor(arg) => ("gvisor", arg.serve),
			};

			// Verify the server settings.
			assert_eq!(kind, backend);
			assert!(!serve.listen);
			assert_eq!(serve.namespaces, Some(PathBuf::from("/namespaces.sock")));
			assert_eq!(serve.output_path, PathBuf::from("/output"));
			assert_eq!(serve.tangram_path, PathBuf::from("/tangram"));
			assert_eq!(serve.url.to_string(), "http+stdio://localhost");
			assert_eq!(serve.http2.connection_window_size, 1234);
			assert_eq!(serve.http2.max_concurrent_reset_streams, 5);
			assert_eq!(serve.http2.max_concurrent_streams, Some(6));
			assert_eq!(serve.http2.stream_window_size, 7890);
		}
	}

	#[cfg(target_os = "linux")]
	#[test]
	fn linux_init_requires_the_server_paths() {
		let args =
			Parser::try_parse_from(&["test", "--backend", "builtin"].map(std::ffi::OsStr::new))
				.unwrap()
				.args;
		assert!(args.arg().is_err());
	}
}
