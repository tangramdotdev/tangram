use {super::Builder, crate::prelude::*};

#[test]
fn spawn_arg_preserves_executable_and_stdin_ids() {
	let file_id = tg::file::Id::new(b"executable");
	let artifact = tg::Artifact::with_id(file_id.clone().into());

	let blob_id = tg::blob::Id::new(b"stdin");
	let blob = tg::Blob::with_id(blob_id.clone());

	let executable = tg::command::Executable {
		artifact: Some(artifact),
		path: Some("bin/example".into()),
	};
	let arg = Builder::new()
		.executable(executable)
		.stdin(blob)
		.build_spawn_arg()
		.unwrap();

	assert_eq!(arg.executable.artifact, Some(file_id.clone().into()));
	assert_eq!(arg.stdin, Some(blob_id.clone()));
	let builder = Builder::try_with_spawn_arg(arg).unwrap();
	let artifact = builder.executable.unwrap().artifact.unwrap();
	let stdin = builder.stdin.unwrap();
	assert_eq!(artifact.id(), file_id.into());
	assert_eq!(stdin.id(), blob_id);
}

#[test]
fn module_commands_run_the_builtin_runtime_for_the_module_kind() {
	let source = tg::module::Source::Path("main.tg.py".into());
	let module = tg::Module {
		kind: tg::module::Kind::Python,
		referent: tg::Referent::with_node(source),
	};
	let args = [
		tg::command::Value::String(tg::Value::String("raw".to_owned())),
		tg::command::Value::Value(tg::Value::Number(42.0)),
	];
	let builder = Builder::with_module(module, Some("default".to_owned()), args);
	let args = builder
		.args
		.iter()
		.map(|arg| match arg {
			tg::command::Value::String(tg::Value::String(string)) => string.clone(),
			tg::command::Value::String(_) | tg::command::Value::Value(_) => "<value>".to_owned(),
		})
		.collect::<Vec<_>>();
	assert_eq!(
		args,
		[
			"builtin", "python", "--export", "default", "<value>", "-a", "raw", "-A", "<value>"
		]
	);
	let executable = builder.executable.unwrap();
	assert!(executable.artifact.is_none());
	assert_eq!(executable.path.unwrap(), std::path::Path::new("tg"));
}
