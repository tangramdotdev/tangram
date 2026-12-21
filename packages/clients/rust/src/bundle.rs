use {
	crate::prelude::*,
	futures::{TryStreamExt as _, stream::FuturesOrdered},
	std::path::{Path, PathBuf},
};

const TANGRAM_STORE_PATH: &str = ".tangram/store";

pub async fn bundle(artifact: &tg::Artifact) -> tg::Result<tg::Artifact> {
	let instance = tg::instance()?;
	bundle_with_instance(artifact, instance).await
}

pub async fn bundle_with_instance<I>(
	artifact: &tg::Artifact,
	instance: &I,
) -> tg::Result<tg::Artifact>
where
	I: tg::Instance,
{
	let dependencies = Box::pin(artifact.recursive_dependencies_with_instance(instance)).await?;
	if dependencies.is_empty() {
		return Ok(artifact.clone());
	}
	let entries = dependencies
		.into_iter()
		.map(|id| async move {
			let artifact = tg::Artifact::with_id(id.clone());
			let artifact = remove_dependencies(instance, &artifact, 3).await?;
			Ok::<_, tg::Error>((id.to_string(), artifact))
		})
		.collect::<FuturesOrdered<_>>()
		.try_collect()
		.await?;
	let artifacts = tg::Directory::with_entries(entries);
	let directory = artifact
		.clone()
		.try_unwrap_directory()
		.map_err(|_| tg::error!("the artifact must be a directory"))?;
	let directory = remove_dependencies(instance, &directory.into(), 0)
		.await?
		.try_unwrap_directory()
		.map_err(|_| tg::error!("the artifact must be a directory"))?;
	let directory = directory
		.to_builder_with_instance(instance)
		.await?
		.add_with_instance(instance, TANGRAM_STORE_PATH.as_ref(), artifacts.into())
		.await?
		.build();

	Ok(directory.into())
}

async fn remove_dependencies<I>(
	instance: &I,
	artifact: &tg::Artifact,
	depth: usize,
) -> tg::Result<tg::Artifact>
where
	I: tg::Instance,
{
	match artifact {
		tg::Artifact::Directory(directory) => {
			let entries = Box::pin(async move {
				directory
					.entries_with_instance(instance)
					.await?
					.iter()
					.map(|(name, artifact)| async move {
						let artifact = remove_dependencies(instance, artifact, depth + 1).await?;
						Ok::<_, tg::Error>((name.clone(), artifact))
					})
					.collect::<FuturesOrdered<_>>()
					.try_collect()
					.await
			})
			.await?;
			let directory = tg::Directory::with_entries(entries);
			Ok(directory.into())
		},
		tg::Artifact::File(file) => {
			let contents = file.contents_with_instance(instance).await?;
			let executable = file.executable_with_instance(instance).await?;
			let file = tg::File::builder()
				.contents(contents)
				.executable(executable)
				.build()?;
			Ok(file.into())
		},
		tg::Artifact::Symlink(symlink) => {
			let artifact = symlink.artifact_with_instance(instance).await?;
			let path = symlink.path_with_instance(instance).await?;
			let mut target = PathBuf::new();
			if let Some(artifact) = artifact {
				for _ in 0..depth.saturating_sub(1) {
					target.push("..");
				}
				target.push(TANGRAM_STORE_PATH);
				target.push(artifact.id().to_string());
			}
			if let Some(path) = path {
				target.push(path);
			}
			if target == Path::new("") {
				return Err(tg::error!("invalid symlink"));
			}
			Ok(tg::Symlink::with_path(target).into())
		},
	}
}
