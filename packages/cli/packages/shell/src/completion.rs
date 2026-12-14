use usage_rs as usage;

/// Generate shell completions.
#[derive(Clone, Copy, Debug, usage::Args)]
pub struct Args {
	/// The shell to generate completions for.
	#[usage(value_enum)]
	shell: crate::Kind,
}

pub fn run(args: Args, completion: impl FnOnce(usage::complete::Shell) -> String) {
	let shell = match args.shell {
		crate::Kind::Bash => usage::complete::Shell::Bash,
		crate::Kind::Fish => usage::complete::Shell::Fish,
		crate::Kind::Nu => usage::complete::Shell::Nu,
		crate::Kind::Zsh => usage::complete::Shell::Zsh,
	};
	let script = completion(shell);
	if args.shell == crate::Kind::Nu {
		println!("export-env {{\n{script}\n}}\nexport alias tg = tangram");
	} else {
		print!("{script}");
	}
}
