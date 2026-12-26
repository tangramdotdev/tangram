use {crate::prelude::*, futures::FutureExt as _, tangram_uri::Uri};

#[derive(
	Clone,
	Copy,
	Debug,
	derive_more::Display,
	derive_more::FromStr,
	deser::Deserialize,
	deser::Serialize,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[display(rename_all = "snake_case")]
#[from_str(rename_all = "snake_case")]
pub enum ArchiveFormat {
	Tar,
	Zip,
}

#[derive(
	Clone,
	Copy,
	Debug,
	derive_more::Display,
	derive_more::FromStr,
	deser::Deserialize,
	deser::Serialize,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[display(rename_all = "lowercase")]
#[from_str(rename_all = "lowercase")]
pub enum CompressionFormat {
	Bz2,
	Gz,
	Xz,
	Zst,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub struct DownloadOptions {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checksum: Option<tg::checksum::Algorithm>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub mode: Option<DownloadMode>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	derive_more::Display,
	derive_more::FromStr,
	deser::Deserialize,
	deser::Serialize,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[display(rename_all = "snake_case")]
#[from_str(rename_all = "snake_case")]
pub enum DownloadMode {
	#[default]
	Raw,
	Decompress,
	Extract,
}

pub async fn archive(
	artifact: &tg::Artifact,
	format: tg::ArchiveFormat,
	compression: Option<tg::CompressionFormat>,
) -> tg::Result<tg::Blob> {
	let instance = tg::instance()?;
	archive_with_instance(artifact, instance, format, compression)
		.boxed_local()
		.await
}

pub async fn archive_with_instance<I>(
	artifact: &tg::Artifact,
	instance: &I,
	format: tg::ArchiveFormat,
	compression: Option<tg::CompressionFormat>,
) -> tg::Result<tg::Blob>
where
	I: tg::Instance,
{
	validate_archive_artifact_with_instance(artifact, instance).await?;
	let mut args = vec![tg::Value::from("builtin"), "archive".into()];
	if let Some(compression) = compression {
		args.extend(["--compression".into(), compression.to_string().into()]);
	}
	args.extend([
		"--format".into(),
		format.to_string().into(),
		"--input".into(),
		artifact.clone().into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
	]);
	let arg = tg::process::Arg {
		args,
		executable: Some(tg::command::Executable {
			artifact: None,
			path: Some("tg".into()),
		}),
		host: Some(tg::host::current().to_owned()),
		name: "archive".into(),
		..Default::default()
	};
	let output = tg::process::build_with_instance(instance, arg).await?;
	let file: tg::File = output.try_into()?;
	let blob = file.contents_with_instance(instance).await?;

	Ok(blob)
}

pub async fn validate_archive_artifact_with_instance<I>(
	artifact: &tg::Artifact,
	instance: &I,
) -> tg::Result<()>
where
	I: tg::Instance,
{
	match artifact {
		tg::Artifact::Directory(directory) => {
			for artifact in directory.entries_with_instance(instance).await?.values() {
				Box::pin(validate_archive_artifact_with_instance(artifact, instance)).await?;
			}
		},
		tg::Artifact::File(file) => {
			if !file.dependencies_with_instance(instance).await?.is_empty() {
				return Err(tg::error!("cannot archive a file with dependencies"));
			}
		},
		tg::Artifact::Symlink(symlink) => {
			if symlink.artifact_with_instance(instance).await?.is_some() {
				return Err(tg::error!("cannot archive a symlink with an artifact"));
			}
			if symlink.path_with_instance(instance).await?.is_none() {
				return Err(tg::error!("cannot archive a symlink without a path"));
			}
		},
	}

	Ok(())
}

#[must_use]
pub fn archive_command(
	artifact: &tg::Artifact,
	format: tg::ArchiveFormat,
	compression: Option<tg::CompressionFormat>,
) -> tg::Command {
	let mut args: Vec<tg::command::Value> = vec!["builtin".into(), "archive".into()];
	if let Some(compression) = compression {
		args.extend(["--compression".into(), compression.to_string().into()]);
	}
	args.extend([
		"--format".into(),
		format.to_string().into(),
		"--input".into(),
		artifact.clone().into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
	]);
	let executable = tg::command::Executable {
		artifact: None,
		path: Some("tg".into()),
	};
	let host = tg::host::current();
	tg::Command::builder()
		.host(host)
		.executable(executable)
		.args(args)
		.finish()
		.expect("the command builder should be complete")
}

pub async fn checksum(
	input: tg::Either<&tg::Blob, &tg::File>,
	algorithm: tg::checksum::Algorithm,
) -> tg::Result<tg::Checksum> {
	let instance = tg::instance()?;
	checksum_with_instance(input, instance, algorithm)
		.boxed_local()
		.await
}

pub async fn checksum_with_instance<I>(
	input: tg::Either<&tg::Blob, &tg::File>,
	instance: &I,
	algorithm: tg::checksum::Algorithm,
) -> tg::Result<tg::Checksum>
where
	I: tg::Instance,
{
	let input = match input {
		tg::Either::Left(blob) => tg::File::with_contents(blob.clone()),
		tg::Either::Right(file) => file.clone(),
	};
	let args = vec![
		tg::Value::from("builtin"),
		"checksum".into(),
		"--algorithm".into(),
		algorithm.to_string().into(),
		"--input".into(),
		input.into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
	];
	let arg = tg::process::Arg {
		args,
		executable: Some(tg::command::Executable {
			artifact: None,
			path: Some("tg".into()),
		}),
		host: Some(tg::host::current().to_owned()),
		name: "checksum".into(),
		..Default::default()
	};
	let output = tg::process::build_with_instance(instance, arg).await?;
	let output: tg::File = output.try_into()?;
	let checksum = output
		.text_with_instance(instance)
		.await?
		.parse()
		.map_err(|error| tg::error!(!error, "failed to parse the checksum"))?;

	Ok(checksum)
}

#[must_use]
pub fn checksum_command(
	input: tg::Either<tg::Blob, tg::File>,
	algorithm: tg::checksum::Algorithm,
) -> tg::Command {
	let input = match input {
		tg::Either::Left(blob) => tg::File::with_contents(blob),
		tg::Either::Right(file) => file,
	};
	let args: Vec<tg::command::Value> = vec![
		"builtin".into(),
		"checksum".into(),
		"--algorithm".into(),
		algorithm.to_string().into(),
		"--input".into(),
		input.into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
	];
	let executable = tg::command::Executable {
		artifact: None,
		path: Some("tg".into()),
	};
	let host = tg::host::current();
	tg::Command::builder()
		.host(host)
		.executable(executable)
		.args(args)
		.finish()
		.expect("the command builder should be complete")
}

pub async fn compress(input: &tg::Blob, format: tg::CompressionFormat) -> tg::Result<tg::Blob> {
	let instance = tg::instance()?;
	compress_with_instance(input, instance, format)
		.boxed_local()
		.await
}

pub async fn compress_with_instance<I>(
	input: &tg::Blob,
	instance: &I,
	format: tg::CompressionFormat,
) -> tg::Result<tg::Blob>
where
	I: tg::Instance,
{
	let input = tg::File::with_contents(input.clone());
	let args = vec![
		tg::Value::from("builtin"),
		"compress".into(),
		"--format".into(),
		format.to_string().into(),
		"--input".into(),
		input.into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
	];
	let arg = tg::process::Arg {
		args,
		executable: Some(tg::command::Executable {
			artifact: None,
			path: Some("tg".into()),
		}),
		host: Some(tg::host::current().to_owned()),
		name: "compress".into(),
		..Default::default()
	};
	let output = tg::process::build_with_instance(instance, arg).await?;
	let file: tg::File = output.try_into()?;
	let blob = file.contents_with_instance(instance).await?;

	Ok(blob)
}

#[must_use]
pub fn compress_command(
	input: tg::Either<tg::Blob, tg::File>,
	format: tg::CompressionFormat,
) -> tg::Command {
	let input = match input {
		tg::Either::Left(blob) => tg::File::with_contents(blob),
		tg::Either::Right(file) => file,
	};
	let args: Vec<tg::command::Value> = vec![
		"builtin".into(),
		"compress".into(),
		"--format".into(),
		format.to_string().into(),
		"--input".into(),
		input.into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
	];
	let executable = tg::command::Executable {
		artifact: None,
		path: Some("tg".into()),
	};
	let host = tg::host::current();
	tg::Command::builder()
		.host(host)
		.executable(executable)
		.args(args)
		.finish()
		.expect("the command builder should be complete")
}

pub async fn decompress(input: &tg::Blob) -> tg::Result<tg::Blob> {
	let instance = tg::instance()?;
	decompress_with_instance(input, instance)
		.boxed_local()
		.await
}

pub async fn decompress_with_instance<I>(input: &tg::Blob, instance: &I) -> tg::Result<tg::Blob>
where
	I: tg::Instance,
{
	let input = tg::File::with_contents(input.clone());
	let args = vec![
		tg::Value::from("builtin"),
		"decompress".into(),
		"--input".into(),
		input.into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
	];
	let arg = tg::process::Arg {
		args,
		executable: Some(tg::command::Executable {
			artifact: None,
			path: Some("tg".into()),
		}),
		host: Some(tg::host::current().to_owned()),
		name: "decompress".into(),
		..Default::default()
	};
	let output = tg::process::build_with_instance(instance, arg).await?;
	let file: tg::File = output.try_into()?;
	let blob = file.contents_with_instance(instance).await?;

	Ok(blob)
}

#[must_use]
pub fn decompress_command(input: tg::Either<tg::Blob, tg::File>) -> tg::Command {
	let input = match input {
		tg::Either::Left(blob) => tg::File::with_contents(blob),
		tg::Either::Right(file) => file,
	};
	let args: Vec<tg::command::Value> = vec![
		"builtin".into(),
		"decompress".into(),
		"--input".into(),
		input.into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
	];
	let executable = tg::command::Executable {
		artifact: None,
		path: Some("tg".into()),
	};
	let host = tg::host::current();
	tg::Command::builder()
		.host(host)
		.executable(executable)
		.args(args)
		.finish()
		.expect("the command builder should be complete")
}

pub async fn download(
	url: &Uri,
	checksum: Option<&tg::Checksum>,
	options: Option<DownloadOptions>,
) -> tg::Result<tg::Either<tg::Blob, tg::Artifact>> {
	let instance = tg::instance()?;
	download_with_instance(instance, url, checksum, options)
		.boxed_local()
		.await
}

pub async fn download_with_instance<I>(
	instance: &I,
	url: &Uri,
	checksum: Option<&tg::Checksum>,
	options: Option<DownloadOptions>,
) -> tg::Result<tg::Either<tg::Blob, tg::Artifact>>
where
	I: tg::Instance,
{
	let checksum = checksum.cloned().unwrap_or_default();
	let mut options = options.unwrap_or_default();
	options.checksum.get_or_insert(checksum.algorithm());
	let mode = options.mode.unwrap_or_default();
	let mut args = vec![tg::Value::from("builtin"), "download".into()];
	if let Some(algorithm) = options.checksum {
		args.extend(["--checksum".into(), algorithm.to_string().into()]);
	}
	args.extend([
		"--mode".into(),
		mode.to_string().into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
		url.to_string().into(),
	]);
	let arg = tg::process::Arg {
		args,
		checksum: Some(checksum),
		executable: Some(tg::command::Executable {
			artifact: None,
			path: Some("tg".into()),
		}),
		host: Some(tg::host::current().to_owned()),
		name: "download".into(),
		network: Some(tg::sandbox::Network::default()),
		..Default::default()
	};
	let output = tg::process::build_with_instance(instance, arg).await?;
	let output = match mode {
		tg::DownloadMode::Raw => {
			let file: tg::File = output.try_into()?;
			let blob = file.contents_with_instance(instance).await?;
			tg::Either::Left(blob)
		},
		tg::DownloadMode::Decompress | tg::DownloadMode::Extract => {
			tg::Either::Right(output.try_into()?)
		},
	};

	Ok(output)
}

#[must_use]
pub fn download_command(url: &Uri, options: Option<DownloadOptions>) -> tg::Command {
	let options = options.unwrap_or_default();
	let mut args: Vec<tg::command::Value> = vec!["builtin".into(), "download".into()];
	if let Some(algorithm) = options.checksum {
		args.extend(["--checksum".into(), algorithm.to_string().into()]);
	}
	args.extend([
		"--mode".into(),
		options.mode.unwrap_or_default().to_string().into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
		url.to_string().into(),
	]);
	let executable = tg::command::Executable {
		artifact: None,
		path: Some("tg".into()),
	};
	let host = tg::host::current();
	tg::Command::builder()
		.host(host)
		.executable(executable)
		.args(args)
		.finish()
		.expect("the command builder should be complete")
}

pub async fn extract(input: &tg::Blob) -> tg::Result<tg::Artifact> {
	let instance = tg::instance()?;
	extract_with_instance(instance, input).boxed_local().await
}

pub async fn extract_with_instance<I>(instance: &I, input: &tg::Blob) -> tg::Result<tg::Artifact>
where
	I: tg::Instance,
{
	let input = tg::File::with_contents(input.clone());
	let args = vec![
		tg::Value::from("builtin"),
		"extract".into(),
		"--input".into(),
		input.into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
	];
	let arg = tg::process::Arg {
		args,
		executable: Some(tg::command::Executable {
			artifact: None,
			path: Some("tg".into()),
		}),
		host: Some(tg::host::current().to_owned()),
		name: "extract".into(),
		..Default::default()
	};
	let output = tg::process::build_with_instance(instance, arg).await?;
	let artifact = output.try_into()?;
	Ok(artifact)
}

#[must_use]
pub fn extract_command(input: &tg::Blob) -> tg::Command {
	let input = tg::File::with_contents(input.clone());
	let args: Vec<tg::command::Value> = vec![
		"builtin".into(),
		"extract".into(),
		"--input".into(),
		input.into(),
		"--output".into(),
		tg::Placeholder::new("output").into(),
	];
	let executable = tg::command::Executable {
		artifact: None,
		path: Some("tg".into()),
	};
	let host = tg::host::current();
	tg::Command::builder()
		.host(host)
		.executable(executable)
		.args(args)
		.finish()
		.expect("the command builder should be complete")
}
