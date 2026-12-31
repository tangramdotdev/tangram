use {
	super::*,
	std::ffi::{OsStr, OsString},
};

#[test]
fn spec_version_matches_the_package_version() {
	assert_eq!(Args::spec().version, Some(env!("CARGO_PKG_VERSION")));
}

#[test]
fn implicit_run_matches_explicit_run() {
	for (prefix, trailing) in [
		(vec![], vec![".#install"]),
		(vec![], vec!["-A", "true", ".#install"]),
		(
			vec!["--quiet"],
			vec!["./package#build", "--", "two words", "--help", ""],
		),
		(
			vec!["--directory", ".#install"],
			vec![".#install", "-a", "first", "-A", "true", "-a", "second"],
		),
		(vec![], vec!["some-tag", "--watch", "--", "argument"]),
		(vec![], vec!["--", ".#install"]),
	] {
		let implicit = [prefix.clone(), trailing.clone()].concat();
		let explicit = [prefix, vec!["run"], trailing].concat();
		let implicit = parse(&implicit).unwrap();
		let explicit = parse(&explicit).unwrap();
		assert!(matches!(implicit.command, Command::Run(_)));
		assert_eq!(format!("{implicit:?}"), format!("{explicit:?}"));
	}
}

#[test]
fn builtins_and_aliases_take_precedence() {
	let args = parse(&["check", "."]).unwrap();
	assert!(matches!(args.command, Command::Check(_)));
	let args = parse(&["health"]).unwrap();
	assert!(matches!(args.command, Command::Health(_)));
	let args = parse(&["r", ".#install"]).unwrap();
	assert!(matches!(args.command, Command::Run(_)));
}

#[test]
fn verbosity_flags_are_global() {
	for words in [
		&["-v", "build", "."][..],
		&["build", "--verbose", "."],
		&["process", "get", "-v", "foo"],
		&["-v", "."],
	] {
		let args = parse(words).unwrap();
		assert!(args.global.verbosity.verbose());
	}
	for words in [&["-q", "build", "."][..], &["build", "--quiet", "."]] {
		let args = parse(words).unwrap();
		assert!(args.global.verbosity.quiet());
	}
}

#[test]
fn process_commands_forward_flags_after_the_reference() {
	for prefix in [&["build"][..], &["exec"], &["run"], &["r"], &[], &["spawn"]] {
		for values in [
			&["--help"][..],
			&["-q", "-v", "--verbose", "--quiet"],
			&["-A", "true"],
			&["--not-a-real-option"],
			&["first", "--", "-A"],
			&["first", "--"],
			&["--", "--bootstrap"],
		] {
			let words = [prefix, &[".#install"], values].concat();
			let trailing = match parse(&words).unwrap().command {
				Command::Build(args) => args.trailing,
				Command::Exec(args) => args.trailing,
				Command::Run(args) => args.trailing,
				Command::Spawn(args) => args.trailing,
				_ => panic!("expected a process command"),
			};
			assert_eq!(trailing, values.strip_prefix(&["--"]).unwrap_or(values));
		}
	}
	assert!(matches!(
		parse(&["run", "--help"]),
		Err(usage::Error::Help { .. })
	));
	assert!(matches!(
		parse(&["check", "--not-a-real-option"]),
		Err(usage::Error::UnknownFlag { .. })
	));
}

#[test]
fn run_orders_arguments() {
	use tangram_cli_core::Argument;
	let Command::Run(args) = parse(&[
		"run",
		"-a",
		"--help",
		"--arg-value",
		"42",
		"--arg-string",
		"hello",
		"-A",
		"-3",
		"foo",
	])
	.unwrap()
	.command
	else {
		panic!("expected run");
	};
	let [
		Argument::String(first),
		Argument::Value(tg::Value::Number(42.0)),
		Argument::String(second),
		Argument::Value(tg::Value::Number(-3.0)),
	] = args.options.spawn.arguments.as_slice()
	else {
		panic!("expected alternating strings and values");
	};
	assert_eq!(first, "--help");
	assert_eq!(second, "hello");
}

#[test]
fn local_leaves_the_reference_for_the_command() {
	assert!(parse(&["get", "--local", "."]).is_ok());
	assert!(parse(&["get", "--local=false", "."]).is_err());
}

#[test]
fn checkout_arguments_require_a_path_when_explicit() {
	assert!(parse(&["run", "--checkout=", ".#install"]).is_err());
	assert!(parse(&["run", "--checkout", ".#install"]).is_ok());
}

#[test]
fn sandbox_run_preserves_fixed_arity_and_raw_argv() {
	use std::os::unix::ffi::OsStringExt as _;

	let mut argv = [
		"tg", "sandbox", "run", "--bind", "/one", "/two", "--bind", "/three", "/four", "--",
	]
	.map(OsString::from)
	.to_vec();
	let raw = OsString::from_vec(vec![0xff]);
	argv.push(raw.clone());
	let args =
		Args::try_parse_from(&argv.iter().map(OsString::as_os_str).collect::<Vec<_>>()).unwrap();
	let Command::Sandbox(tangram_cli_sandbox::Args {
		command: tangram_cli_sandbox::Command::Run(args),
	}) = args.command
	else {
		panic!("expected sandbox run");
	};
	let options = args.options;
	assert_eq!(
		options.binds,
		["/one", "/two", "/three", "/four"].map(std::path::PathBuf::from)
	);
	assert_eq!(options.command, [raw]);

	let args = parse(&["--config", "root.json", "sandbox", "run"]).unwrap();
	let Command::Sandbox(tangram_cli_sandbox::Args {
		command: tangram_cli_sandbox::Command::Run(args),
	}) = args.command
	else {
		panic!("expected sandbox run");
	};
	assert!(args.config.is_none());
	assert_eq!(args.options, tangram_cli_sandbox::run::Options::default());
	let args = parse(&[
		"sandbox",
		"run",
		"--config",
		"launch.json",
		"--bind",
		"/one",
		"/two",
	])
	.unwrap();
	let Command::Sandbox(tangram_cli_sandbox::Args {
		command: tangram_cli_sandbox::Command::Run(args),
	}) = args.command
	else {
		panic!("expected sandbox run");
	};
	let error = tangram_cli_sandbox::run::run(args).unwrap_err();
	assert_eq!(
		error.message().as_deref(),
		Some("cannot combine --config with launch options")
	);
	assert!(parse(&["sandbox", "run", "--bind", "/one", "--", "command"]).is_err());
}

#[test]
fn repeated_scalar_flags_override_earlier_values() {
	let args = parse(&[
		"--directory",
		"/one",
		"--directory",
		"/two",
		"run",
		"--view",
		"inline",
		"--view",
		"none",
		".#install",
	])
	.unwrap();
	assert_eq!(
		args.global.directory,
		Some(std::path::PathBuf::from("/two"))
	);
	let Command::Run(args) = args.command else {
		panic!("expected run");
	};
	assert!(matches!(
		args.options.view,
		Some(tangram_cli_process::run::View::None)
	));
}

#[test]
fn command_metadata() {
	fn check(command: &usage::spec::CommandMeta<'_>, path: &str) {
		for flag in command.flags {
			let name = flag.value_name.unwrap_or(flag.flag.name);
			assert!(!name.contains('.'), "{path} exposes {name}");
		}
		for child in command.subcommands {
			let path = format!("{path} {}", child.cmd.name);
			if child.hide {
				continue;
			}
			assert!(
				child.about.is_some_and(|s| !s.trim().is_empty()),
				"{path} has no description"
			);
			check(child, &path);
		}
	}
	check(Args::spec().root, "tg");
}

#[test]
fn valueless_flags_reject_attached_values() {
	assert!(parse(&["build", "--public=false", ".#install"]).is_err());
	assert!(parse(&["run", "-a", "--public=false", ".#install"]).is_ok());
	assert!(parse(&["run", "--arg-string=", ".#install"]).is_ok());
}

fn parse<'a>(words: &[&'a str]) -> Result<Args, usage::Error<'static, 'a>> {
	let argv = words.iter().copied().map(OsStr::new).collect::<Vec<_>>();
	Args::parse_from(&argv)
}
