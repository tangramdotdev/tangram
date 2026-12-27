use {self::client::Client, std::time::Duration, tangram_client::prelude::*, tangram_uri::Uri};

mod client;
mod object;

#[derive(Clone, derive_more::Debug)]
pub struct Config {
	pub access_key: String,

	pub bucket: String,

	pub connect_retry: tangram_futures::retry::Options,

	pub connect_timeout: Duration,

	pub endpoint: Uri,

	pub express: bool,

	pub path_style: bool,

	pub pool: tangram_pool::Options,

	pub region: String,

	pub request_retry: tangram_futures::retry::Options,

	pub request_timeout: Duration,

	#[debug(skip)]
	pub secret_key: String,

	pub session_refresh_buffer: Duration,
}

pub struct Archive {
	client: Client,
}

impl Archive {
	#[must_use = "the archive construction result must be checked"]
	pub fn new(config: &Config) -> tg::Result<Self> {
		let client = Client::new(config)?;

		Ok(Self { client })
	}
}

impl tangram_archive::Archive for Archive {
	async fn delete_object(&self, arg: tangram_archive::object::delete::Arg) -> tg::Result<()> {
		self.delete_object(arg).await
	}

	async fn delete_object_batch(
		&self,
		args: Vec<tangram_archive::object::delete::Arg>,
	) -> tg::Result<()> {
		self.delete_object_batch(args).await
	}

	async fn put_object(&self, arg: tangram_archive::object::put::Arg) -> tg::Result<()> {
		self.put_object(arg).await
	}

	async fn put_object_batch(
		&self,
		args: Vec<tangram_archive::object::put::Arg>,
	) -> tg::Result<()> {
		self.put_object_batch(args).await
	}

	async fn try_get_object(
		&self,
		arg: tangram_archive::object::get::Arg,
	) -> tg::Result<tangram_archive::object::get::Output> {
		self.try_get_object(arg).await
	}
}

#[cfg(test)]
mod tests {
	use {super::*, bytes::Bytes, std::str::FromStr as _};

	#[ignore = "requires S3 credentials"]
	#[tokio::test]
	async fn put_and_get_object() {
		let access_key = std::env::var("TANGRAM_S3_ACCESS_KEY").unwrap();
		let bucket = std::env::var("TANGRAM_S3_BUCKET").unwrap();
		let endpoint = std::env::var("TANGRAM_S3_ENDPOINT").unwrap();
		let region = std::env::var("TANGRAM_S3_REGION").unwrap();
		let secret_key = std::env::var("TANGRAM_S3_SECRET_KEY").unwrap();
		let config = Config {
			access_key,
			bucket,
			connect_retry: tangram_futures::retry::Options::default(),
			connect_timeout: Duration::from_secs(1),
			endpoint: Uri::from_str(&endpoint).unwrap(),
			express: false,
			path_style: std::env::var("TANGRAM_S3_PATH_STYLE").is_ok_and(|value| value == "true"),
			pool: tangram_pool::Options {
				max: 4,
				min: 2,
				shared: 1,
				time_to_live: None,
			},
			region,
			request_retry: tangram_futures::retry::Options::default(),
			request_timeout: Duration::from_mins(1),
			secret_key,
			session_refresh_buffer: Duration::from_mins(1),
		};
		let archive = Archive::new(&config).unwrap();
		let bytes = Bytes::from_static(b"tangram S3 archive integration test");
		let id = tg::object::Id::new(tg::object::Kind::Blob, &bytes);
		let put = [42; 16];
		let arg = tangram_archive::object::put::Arg {
			bytes: bytes.clone(),
			id: id.clone(),
			put,
		};
		archive.put_object(arg).await.unwrap();
		let arg = tangram_archive::object::get::Arg { id: id.clone() };
		let output = archive.try_get_object(arg).await.unwrap();
		let object = output.object.unwrap();
		assert_eq!(object.bytes, bytes);
		assert_eq!(object.put, put);

		let arg = tangram_archive::object::delete::Arg {
			id: id.clone(),
			put: [41; 16],
		};
		archive.delete_object(arg).await.unwrap();
		let arg = tangram_archive::object::get::Arg { id: id.clone() };
		let output = archive.try_get_object(arg).await.unwrap();
		let object = output.object.unwrap();
		assert_eq!(object.bytes, bytes);
		assert_eq!(object.put, put);

		let arg = tangram_archive::object::delete::Arg {
			id: id.clone(),
			put,
		};
		archive.delete_object(arg).await.unwrap();
		let arg = tangram_archive::object::get::Arg { id };
		let output = archive.try_get_object(arg).await.unwrap();
		assert!(output.object.is_none());
	}
}
