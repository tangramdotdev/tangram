use {tangram_archive as archive, tangram_client::prelude::*};

pub use {self::write::Write, archive::object};

pub mod write;

#[derive(derive_more::IsVariant, derive_more::TryUnwrap, derive_more::Unwrap)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Archive {
	S3(tangram_archive_s3::Archive),
}

impl Archive {
	#[must_use = "the archive construction result must be checked"]
	pub fn new_s3(config: &tangram_server_config::S3Archive) -> tg::Result<Self> {
		let pool = tangram_pool::Options {
			max: config.pool.max,
			min: config.pool.min,
			shared: 1,
			time_to_live: config.pool.time_to_live,
		};
		let connect_retry = config.connect_retry.clone().into();
		let request_retry = config.request_retry.clone().into();
		let config = tangram_archive_s3::Config {
			access_key: config.access_key.clone(),
			bucket: config.bucket.clone(),
			connect_retry,
			connect_timeout: config.connect_timeout,
			endpoint: config.endpoint.clone(),
			express: config.express,
			path_style: config.path_style,
			pool,
			region: config.region.clone(),
			request_retry,
			request_timeout: config.request_timeout,
			secret_key: config.secret_key.clone(),
			session_refresh_buffer: config.session_refresh_buffer,
		};
		let archive = tangram_archive_s3::Archive::new(&config)?;

		Ok(Self::S3(archive))
	}
}

impl archive::Archive for Archive {
	async fn delete_object(&self, arg: object::delete::Arg) -> tg::Result<()> {
		match self {
			Self::S3(archive) => archive.delete_object(arg).await,
		}
	}

	async fn delete_object_batch(&self, args: Vec<object::delete::Arg>) -> tg::Result<()> {
		match self {
			Self::S3(archive) => archive.delete_object_batch(args).await,
		}
	}

	async fn put_object(&self, arg: object::put::Arg) -> tg::Result<()> {
		match self {
			Self::S3(archive) => archive.put_object(arg).await,
		}
	}

	async fn put_object_batch(&self, args: Vec<object::put::Arg>) -> tg::Result<()> {
		match self {
			Self::S3(archive) => archive.put_object_batch(args).await,
		}
	}

	async fn try_get_object(&self, arg: object::get::Arg) -> tg::Result<object::get::Output> {
		match self {
			Self::S3(archive) => archive.try_get_object(arg).await,
		}
	}
}
