use {
	std::path::Path,
	tangram_client::prelude::*,
	tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, BufWriter},
};

pub type Writer = dyn AsyncWrite + Send + Sync + Unpin;

/// Write bytes to a file, or stdout when no path is supplied.
pub async fn write(path: Option<&Path>, bytes: &[u8]) -> tg::Result<()> {
	let mut writer = open(path).await?;
	writer
		.write_all(bytes)
		.await
		.map_err(|error| tg::error!(!error, "failed to write the output"))?;
	flush(&mut writer).await
}

pub async fn copy(path: Option<&Path>, reader: &mut (impl AsyncRead + Unpin)) -> tg::Result<()> {
	let mut writer = open(path).await?;
	// Tokio flushes the destination on EOF.
	tokio::io::copy(reader, &mut writer)
		.await
		.map_err(|error| tg::error!(!error, "failed to copy the output"))?;
	Ok(())
}

/// Drain both streams even if the producer or one of the writes fails.
pub async fn with_stdio(
	write: impl AsyncFnOnce(&mut Writer, &mut Writer) -> tg::Result<()>,
) -> tg::Result<()> {
	let mut stdout = BufWriter::new(tokio::io::stdout());
	let mut stderr = BufWriter::new(tokio::io::stderr());
	let result = write(&mut stdout, &mut stderr).await;
	let (stdout, stderr) = tokio::join!(flush(&mut stdout), flush(&mut stderr));
	result.and(stdout).and(stderr)
}

/// Finish pending writes on the same handle before the CLI shuts down its runtime.
pub async fn with_writer(
	path: Option<&Path>,
	write: impl AsyncFnOnce(&mut Writer) -> tg::Result<()>,
) -> tg::Result<()> {
	let mut writer = open(path).await?;
	let result = write(writer.as_mut()).await;
	result.and(flush(&mut writer).await)
}

async fn open(path: Option<&Path>) -> tg::Result<Box<Writer>> {
	if let Some(path) = path {
		let file = tokio::fs::File::create(path).await.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to create the output"),
		)?;
		Ok(Box::new(file))
	} else {
		Ok(Box::new(tokio::io::stdout()))
	}
}

async fn flush(writer: &mut Writer) -> tg::Result<()> {
	writer
		.flush()
		.await
		.map_err(|error| tg::error!(!error, "failed to flush the output"))
}
