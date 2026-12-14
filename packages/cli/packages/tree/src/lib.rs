use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Display a tree for a node.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub alternate_screen: tangram_cli_view::AlternateScreen,

	/// The maximum depth to render, in levels below the root. Zero renders only the root.
	#[usage(long)]
	pub depth: Option<u32>,

	/// The reference to display a tree for.
	pub reference: tg::Reference,

	/// Choose processes or graph for a process root.
	#[usage(default = "processes", long, value_enum)]
	pub tree: tangram_cli_view::Tree,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let args = tangram_cli_view::Args {
		alternate_screen: args.alternate_screen,
		collapse_process_children: false,
		depth: args.depth,
		expand_groups: true,
		expand_metadata: false,
		expand_objects: true,
		expand_organizations: true,
		expand_processes: true,
		expand_sandboxes: true,
		expand_tags: true,
		expand_users: true,
		mode: tangram_cli_view::Mode::Inline,
		reference: args.reference,
		tree: args.tree,
	};
	tangram_cli_view::run(cli, args).await?;
	Ok(())
}
