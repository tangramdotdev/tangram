use {
	crate::{
		Kind,
		util::{self, Mutation, State},
	},
	std::collections::BTreeMap,
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Activate a shell environment.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Set or reload the base environment used between shell activations.
	#[usage(long)]
	pub permanent: bool,

	#[usage(index = 2)]
	pub reference: tg::Reference,

	#[usage(value_enum, index = 1)]
	pub shell: Kind,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	// Restore the environment beneath the active shell.
	let active = util::load_shell_state(util::STATE)?;
	let mut current = std::env::vars().collect::<BTreeMap<_, _>>();
	let mut mutations = Vec::new();
	if let Some(active) = &active {
		mutations = util::restore_shell(active, &mut current);
	}

	// Replace the base before reapplying the current directory's shell.
	let mut base = None;
	let next = if args.permanent {
		if let Some(base) = util::load_shell_state(util::BASE)? {
			mutations.extend(util::restore_shell(&base, &mut current));
		}
		let (changes, state) = activate(cli, &current, args.reference, false).await?;
		util::apply_shell_mutations(&mut current, &changes);
		mutations.extend(changes);
		base = Some(state);
		if active.is_some_and(|state| state.directory) {
			crate::directory::update::reference(cli)?.map(|reference| (reference, true))
		} else {
			None
		}
	} else {
		Some((args.reference, false))
	};

	// Apply the temporary shell.
	if let Some((reference, directory)) = next {
		let (changes, state) = activate(cli, &current, reference, directory).await?;
		mutations.extend(changes);
		mutations.push(util::save_shell_state(util::STATE, &state)?);
	} else if std::env::var_os(util::STATE).is_some() {
		mutations.push(Mutation::Unset {
			key: util::STATE.to_owned(),
		});
	}
	if let Some(base) = base {
		mutations.push(util::save_shell_state(util::BASE, &base)?);
	}

	let code = util::create_shell_code(args.shell, &mutations);
	print!("{code}");

	Ok(())
}

pub(super) async fn activate(
	cli: &mut Cli,
	env: &BTreeMap<String, String>,
	reference: tg::Reference,
	directory: bool,
) -> tg::Result<(Vec<Mutation>, State)> {
	let path = util::build_shell_executable(cli, &reference).await?;
	let target = util::run_shell_executable(&path, env).await?;
	let (mutations, previous, current) = util::create_shell_mutations(env, &target);
	let state = State {
		current,
		directory,
		previous,
		reference,
	};
	Ok((mutations, state))
}
