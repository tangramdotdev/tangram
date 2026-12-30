use {
	tangram_cli_core::{Argument, Cli},
	tangram_client::prelude::*,
	usage_rs as usage,
};

#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(arg_group)]
	pub arguments: Vec<Argument>,

	#[usage(long)]
	pub export: Option<String>,

	pub module: String,

	#[usage(trailing_var_arg)]
	pub trailing: Vec<String>,
}

pub async fn run(cli: &Cli, args: Args) -> tg::Result<tg::process::Outcome> {
	// Get the args.
	let args_ = args
		.arguments
		.into_iter()
		.map(tg::Value::from)
		.chain(args.trailing.into_iter().map(tg::Value::String))
		.map(|value| value.to_data())
		.collect();

	// Get the cwd.
	let cwd = std::env::current_dir()
		.map_err(|error| tg::error!(!error, "failed to get the current directory"))?;

	// Get the env.
	let env = tg::process::env()?
		.into_iter()
		.map(|(key, value)| (key, value.to_data()))
		.collect();

	// Get the module.
	let module = if args.module.starts_with("tg.module(") {
		args.module
			.parse::<tg::Value>()?
			.try_unwrap_module()
			.map_err(|_| tg::error!("expected a python module"))?
			.to_data()
	} else {
		let path = std::fs::canonicalize(&args.module)
			.map_err(|error| tg::error!(!error, "failed to canonicalize the module path"))?;
		let name = path
			.file_name()
			.and_then(|name| name.to_str())
			.unwrap_or_default();
		if name != "tangram.py" && !name.ends_with(".tg.py") {
			return Err(tg::error!("expected tangram.py or a .tg.py module"));
		}
		tg::module::Data {
			kind: tg::module::Kind::Python,
			referent: tg::Referent::with_node(tg::module::data::Source::Path(path)),
		}
	};
	if module.kind != tg::module::Kind::Python {
		return Err(tg::error!("expected a python module"));
	}

	// Create the client.
	let client = cli.create_client()?;

	// Connect the client.
	client.connect().await?;

	// Create the arg.
	let token = client.context().token();
	let url = client.url().to_string();
	let instance = tg::instance::dynamic::Instance::new(client);
	let main_runtime_handle = tokio::runtime::Handle::current();
	let arg = tangram_python::Arg {
		args: args_,
		cwd,
		env,
		export: args.export,
		instance,
		main_runtime_handle,
		module,
		token,
		url,
	};

	// Run.
	let tangram_python::Outcome {
		error,
		exit,
		output,
		..
	} = Cli::spawn_thread(move || tangram_python::run(arg))
		.await
		.map_err(|error| tg::error!(!error, "the python thread failed"))?;

	let outcome = tg::process::Outcome {
		checksum: None,
		error,
		exit,
		output,
	};
	Ok(outcome)
}
