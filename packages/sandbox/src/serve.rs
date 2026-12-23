use {std::path::PathBuf, tangram_client::prelude::*, tangram_uri::Uri};

#[derive(Clone, Debug)]
pub struct Arg {
	pub http2: tangram_http::http2::Config,
	pub library_paths: Vec<PathBuf>,
	pub listen: bool,
	pub namespaces: Option<PathBuf>,
	pub output_path: PathBuf,
	pub tangram_path: PathBuf,
	pub url: Uri,
}

pub async fn run(arg: &Arg) -> tg::Result<()> {
	#[cfg(target_os = "linux")]
	if let Some(path) = &arg.namespaces {
		crate::configuration::Namespaces::send(path)?;
	}
	#[cfg(target_os = "linux")]
	// Prevent same-UID workloads from inspecting the server through /proc.
	crate::util::set_dumpable(false)?;
	let server = crate::server::Server::new(crate::server::Arg {
		http2: arg.http2,
		library_paths: arg.library_paths.clone(),
		output_path: arg.output_path.clone(),
		tangram_path: arg.tangram_path.clone(),
	});
	#[cfg(target_os = "linux")]
	if arg.url.scheme() == Some("http+fd") {
		server.serve_detachable().await?;
		return Ok(());
	}
	if arg.listen {
		let listener = crate::server::Server::listen(&arg.url).await?;
		server.serve(listener).await;
	} else {
		let stream = crate::server::Server::connect(&arg.url).await?;
		server.serve_stream(stream).await;
	}
	Ok(())
}
