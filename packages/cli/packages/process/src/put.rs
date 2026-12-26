use {
	tangram_cli_core::Cli, tangram_client::prelude::*, tokio::io::AsyncReadExt as _,
	tokio_util::io::StreamReader, usage_rs as usage,
};

/// Put a process.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// The process children as a JSON array. Omit to leave them unknown or pass [] for a leaf.
	#[usage(long)]
	pub children: Option<String>,

	/// The process data as JSON. Defaults to stdin.
	pub data: Option<String>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	/// Grant public read access.
	#[usage(long)]
	pub public: bool,

	/// Print the complete response as JSON.
	#[usage(long)]
	pub raw: bool,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let data = if let Some(data) = args.data {
		data
	} else {
		let mut data = String::new();
		StreamReader::new(
			tangram_util::io::stdin()
				.map_err(|error| tg::error!(!error, "failed to open stdin"))?,
		)
		.read_to_string(&mut data)
		.await
		.map_err(|error| tg::error!(!error, "failed to read stdin"))?;
		data
	};
	let data: tg::process::Data = deser_json::from_str(&data)
		.map_err(|error| tg::error!(!error, "failed to deserialize the data"))?;
	let children = args
		.children
		.as_deref()
		.map(deser_json::from_str)
		.transpose()
		.map_err(|error| tg::error!(!error, "failed to deserialize the process children"))?;
	let id = data.id.clone();
	let arg = tg::process::put::Arg {
		children,
		data,
		location: args.location.get(),
		public: args.public,
	};
	let output = client
		.put_process(arg)
		.await
		.map_err(|error| tg::error!(!error, %id, "failed to put the process"))?;
	if args.raw {
		Cli::print_raw(&output).await?;
	}
	Ok(())
}
