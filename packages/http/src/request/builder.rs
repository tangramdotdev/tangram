use {
	crate::{Error, body},
	bytes::Bytes,
	futures::Stream,
	tokio::io::AsyncRead,
};

pub trait Ext: Sized {
	/// Put the arg in the query, or prepend it to the body when requested by the header or required by the query.
	fn arg<T, B>(
		self,
		arg: &T,
		body: B,
	) -> Result<http::Result<http::Request<body::arg::Body<B>>>, Error>
	where
		T: deser::Serialize,
		B: http_body::Body<Data = Bytes>;

	fn arg_with_tangram<T, B>(
		self,
		arg: &T,
		body: B,
	) -> Result<http::Result<http::Request<body::arg::Body<B>>>, Error>
	where
		T: deser::Serialize + tangram_serialize::Serialize,
		B: http_body::Body<Data = Bytes>;

	fn arg_with<T, B, F>(
		self,
		arg: &T,
		body: B,
		serialize: F,
	) -> Result<http::Result<http::Request<body::arg::Body<B>>>, Error>
	where
		T: deser::Serialize,
		B: http_body::Body<Data = Bytes>,
		F: FnOnce(body::encoding::Encoding, &T) -> Result<Vec<u8>, Error>;

	fn empty(self) -> http::Result<http::Request<body::Empty>>;

	fn bytes<T>(self, value: T) -> http::Result<http::Request<body::Bytes>>
	where
		T: Into<Bytes>;

	fn json<T>(self, value: T) -> Result<http::Result<http::Request<body::Bytes>>, Error>
	where
		T: deser::Serialize;

	fn stream<S, T, E>(self, value: S) -> http::Result<http::Request<body::Boxed>>
	where
		S: Stream<Item = Result<T, E>> + Send + 'static,
		T: Into<hyper::body::Frame<Bytes>> + 'static,
		E: Into<Error> + 'static;

	fn data_stream<S, T, E>(self, value: S) -> http::Result<http::Request<body::Boxed>>
	where
		S: Stream<Item = Result<T, E>> + Send + 'static,
		T: Into<Bytes> + 'static,
		E: Into<Error> + 'static;

	fn reader<R>(self, value: R) -> http::Result<http::Request<body::Boxed>>
	where
		R: AsyncRead + Send + 'static;

	fn sse<S, E>(self, value: S) -> http::Result<http::Request<body::Boxed>>
	where
		S: Stream<Item = Result<crate::sse::Event, E>> + Send + 'static,
		E: Into<Error> + 'static;
}

impl Ext for http::request::Builder {
	fn arg<T, B>(
		self,
		arg: &T,
		body: B,
	) -> Result<http::Result<http::Request<body::arg::Body<B>>>, Error>
	where
		T: deser::Serialize,
		B: http_body::Body<Data = Bytes>,
	{
		self.arg_with(arg, body, |encoding, arg| {
			encoding.require_json()?;
			Ok(deser_json::to_string(arg)?.into_bytes())
		})
	}

	fn arg_with_tangram<T, B>(
		self,
		arg: &T,
		body: B,
	) -> Result<http::Result<http::Request<body::arg::Body<B>>>, Error>
	where
		T: deser::Serialize + tangram_serialize::Serialize,
		B: http_body::Body<Data = Bytes>,
	{
		self.arg_with(arg, body, body::encoding::Encoding::serialize)
	}

	fn arg_with<T, B, F>(
		mut self,
		arg: &T,
		body: B,
		serialize: F,
	) -> Result<http::Result<http::Request<body::arg::Body<B>>>, Error>
	where
		T: deser::Serialize,
		B: http_body::Body<Data = Bytes>,
		F: FnOnce(body::encoding::Encoding, &T) -> Result<Vec<u8>, Error>,
	{
		// Serialize the arg.
		let query = tangram_uri::query::to_string(arg).ok().filter(|query| {
			// Encode deeply nested arguments in the body.
			query.split('&').all(|pair| pair.matches('[').count() <= 5)
		});
		let arg_in_body = self
			.headers_ref()
			.map(body::arg::get_header)
			.transpose()?
			.unwrap_or(false)
			|| query
				.as_ref()
				.is_none_or(|query| query.len() > body::arg::THRESHOLD);
		let query = query.unwrap_or_default();

		// Set the query.
		let uri = self.uri_ref().cloned().unwrap_or_default();
		let path_and_query = if arg_in_body || query.is_empty() {
			uri.path().parse()?
		} else {
			format!("{}?{query}", uri.path()).parse()?
		};
		let mut parts = uri.into_parts();
		parts.path_and_query = Some(path_and_query);
		self = self.uri(http::Uri::from_parts(parts)?);

		// Create the body.
		let body = if arg_in_body {
			if let Some(headers) = self.headers_mut() {
				headers.insert(body::arg::HEADER, http::HeaderValue::from_static("true"));
				// A cache must not identify a request with an arg in its body by its URI alone.
				headers.insert(
					http::header::CACHE_CONTROL,
					http::HeaderValue::from_static("no-store"),
				);
				headers.remove(http::header::CONTENT_LENGTH);
			}
			let encoding = body::encoding::Encoding::from_content_type(
				self.headers_ref()
					.and_then(|headers| headers.get(http::header::CONTENT_TYPE)),
			)?;
			let bytes = serialize(encoding, arg)?;
			body::arg::Body::with_bytes(body, &bytes)?
		} else {
			if let Some(headers) = self.headers_mut() {
				headers.remove(body::arg::HEADER);
			}
			body::arg::Body::new(body)
		};
		let request = self.body(body);

		Ok(request)
	}

	fn empty(self) -> http::Result<http::Request<body::Empty>> {
		self.header(
			http::header::CONTENT_LENGTH,
			http::HeaderValue::from_static("0"),
		)
		.body(body::Empty::new())
	}

	fn bytes<T>(self, value: T) -> http::Result<http::Request<body::Bytes>>
	where
		T: Into<Bytes>,
	{
		let value = value.into();
		self.header(
			http::header::CONTENT_LENGTH,
			http::HeaderValue::from_str(&value.len().to_string()).unwrap(),
		)
		.body(body::Bytes::new(value))
	}

	fn json<T>(self, value: T) -> Result<http::Result<http::Request<body::Bytes>>, Error>
	where
		T: deser::Serialize,
	{
		let value = deser_json::to_string(&value)?;
		Ok(self.body(body::Bytes::new(value)))
	}

	fn stream<S, T, E>(self, value: S) -> http::Result<http::Request<body::Boxed>>
	where
		S: Stream<Item = Result<T, E>> + Send + 'static,
		T: Into<hyper::body::Frame<Bytes>> + 'static,
		E: Into<Error> + 'static,
	{
		self.body(body::Boxed::with_stream(value))
	}

	fn data_stream<S, T, E>(self, value: S) -> http::Result<http::Request<body::Boxed>>
	where
		S: Stream<Item = Result<T, E>> + Send + 'static,
		T: Into<Bytes> + 'static,
		E: Into<Error> + 'static,
	{
		self.body(body::Boxed::with_data_stream(value))
	}

	fn reader<R>(self, value: R) -> http::Result<http::Request<body::Boxed>>
	where
		R: AsyncRead + Send + 'static,
	{
		self.body(body::Boxed::with_reader(value))
	}

	fn sse<S, E>(self, value: S) -> http::Result<http::Request<body::Boxed>>
	where
		S: Stream<Item = Result<crate::sse::Event, E>> + Send + 'static,
		E: Into<Error> + 'static,
	{
		self.body(body::Boxed::with_sse_stream(value))
	}
}
