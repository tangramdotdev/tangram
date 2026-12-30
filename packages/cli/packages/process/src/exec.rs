use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub use crate::spawn::Options;

/// Replace the current process with the command.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	/// The reference to the command, artifact, or process.
	#[usage(double_dash = "automatic", value_terminator = "--")]
	pub reference: Option<tg::Reference>,

	/// Pass all arguments after the reference to the command.
	#[usage(trailing_var_arg)]
	pub trailing: Vec<String>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let Args {
		options,
		reference,
		trailing,
	} = args;
	let Some(output) = crate::spawn::spawn_inner(cli, options, reference, trailing).await? else {
		return Ok(());
	};

	if output.tag.specifier.is_some() {
		return Err(tg::error!("a tag is not supported for an exec"));
	}

	tg::Process::<tg::Value>::exec_with_instance(&output.client, output.arg).await
}
