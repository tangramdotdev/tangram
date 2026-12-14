use {std::path::PathBuf, tangram_client::prelude::*, usage_rs as usage};

/// Perform an operation on sandbox paths in a user namespace that the parent maps.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(value_enum)]
	pub operation: Operation,

	#[usage(required)]
	pub paths: Vec<PathBuf>,
}

#[derive(Clone, Copy, Debug, usage::ValueEnum)]
pub enum Operation {
	Own,
	Probe,
	Reclaim,
	Remove,
}

pub fn run(args: &Args) -> tg::Result<std::process::ExitCode> {
	let operation = match args.operation {
		Operation::Own => tangram_sandbox::unshare::Operation::Own,
		Operation::Probe => tangram_sandbox::unshare::Operation::Probe,
		Operation::Reclaim => tangram_sandbox::unshare::Operation::Reclaim,
		Operation::Remove => tangram_sandbox::unshare::Operation::Remove,
	};
	tangram_sandbox::unshare::main(operation, &args.paths)
}
