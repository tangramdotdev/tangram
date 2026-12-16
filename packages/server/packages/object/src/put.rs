use {
	crate::Component,
	futures::{FutureExt as _, future},
	num::ToPrimitive as _,
	std::collections::BTreeSet,
	tangram_archive::Archive as _,
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::{Server, Session},
};

#[cfg(test)]
mod tests;

impl Component {
	pub async fn put_object(
		&self,
		session: &Session,
		id: &tg::object::Id,
		arg: tg::object::put::Arg,
	) -> tg::Result<tg::object::put::Output> {
		let location = session.local_location(arg.location.as_ref())?;

		let (mut output, trusted) = match location.clone() {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => (
				self.put_object_region(session, id, arg, region).await?,
				false,
			),
			tg::Location::Local(_) => (self.put_object_local(session, id, arg).await?, false),
			tg::Location::Remote(tg::location::Remote {
				name: remote,
				region,
			}) => {
				self.put_object_remote(session, id, arg, remote, region)
					.await?
			},
		};
		session
			.server
			.components
			.authorization
			.update_tokens_and_location(
				session,
				&mut output.object.options.tokens,
				Some(&mut output.object.options.location),
				&location,
				trusted,
			)?;

		Ok(output)
	}

	async fn put_object_local(
		&self,
		session: &Session,
		id: &tg::object::Id,
		arg: tg::object::put::Arg,
	) -> tg::Result<tg::object::put::Output> {
		self.put_object_local_inner(session, id, arg, false, None)
			.await
	}

	pub(crate) async fn put_object_cached(
		&self,
		session: &Session,
		id: &tg::object::Id,
		arg: tg::object::put::Arg,
		max_expires_at: Option<i64>,
	) -> tg::Result<tg::object::put::Output> {
		self.put_object_local_inner(session, id, arg, true, max_expires_at)
			.await
	}

	async fn put_object_local_inner(
		&self,
		session: &Session,
		id: &tg::object::Id,
		arg: tg::object::put::Arg,
		cached: bool,
		max_expires_at: Option<i64>,
	) -> tg::Result<tg::object::put::Output> {
		let now = session.server.clock.unix_timestamp();
		let permission_expires_at = now
			+ session
				.server
				.config
				.object
				.permission_time_to_live
				.as_secs()
				.to_i64()
				.unwrap();

		// Deserialize the object.
		let data = tg::object::Data::deserialize(id.kind(), arg.bytes.clone())
			.map_err(|error| tg::error!(!error, "failed to deserialize the object"))?;

		// Get the children and check the object's limits.
		let mut children = BTreeSet::new();
		data.children(&mut children);
		tg::object::check_limits(arg.bytes.len(), children.len())
			.map_err(|error| tg::error!(!error, %id, "invalid object"))?;

		let length = match &data {
			tg::object::Data::Blob(blob) => Some(blob.length()),
			_ => None,
		};
		let put = uuid::Uuid::now_v7().into_bytes();

		let put_arg = tangram_server_core::cache::object::put::Arg {
			bytes: Some(arg.bytes.clone()),
			checkout_pointer: None,
			id: id.clone(),
			length,
			put,
		};
		let resources = children.iter().cloned().map(tg::Id::from).collect();
		let subtrees = session.cached_subtrees(resources).await;
		let permission = if Self::post_object_batch_authorize(
			session,
			&arg.children,
			&subtrees,
			&children,
			&BTreeSet::new(),
			&BTreeSet::new(),
		) {
			tg::authorization::permission::object::Permission::Subtree
		} else {
			tg::authorization::permission::object::Permission::Node
		};

		let (node_solvable, node_solved) = match data {
			tg::object::Data::File(file) => match file {
				tg::file::Data::Pointer(_) => (false, true),
				tg::file::Data::Node(node) => (node.solvable(), node.solved()),
			},
			tg::object::Data::Graph(graph) => (graph.solvable(), graph.solved()),
			_ => (false, true),
		};

		let metadata = if let Some(metadata) = arg.metadata {
			metadata
		} else {
			tg::object::Metadata {
				node: tg::object::metadata::Node {
					size: arg.bytes.len().to_u64().unwrap(),
					solvable: node_solvable,
					solved: node_solved,
				},
				..Default::default()
			}
		};
		let account = session
			.server
			.components
			.usage
			.usage_account(session, &session.context.principal)
			.await?;
		let public = arg.public;
		let permission_expires_at =
			max_expires_at.map_or(permission_expires_at, |max| permission_expires_at.min(max));
		let mut subjects = Vec::new();
		match &session.context.principal {
			tg::Principal::Anonymous | tg::Principal::Root => (),
			principal => subjects.push(principal.try_to_subject()?),
		}
		if !cached && (public || matches!(session.context.principal, tg::Principal::Anonymous)) {
			subjects.push(tg::authorization::Subject::Public);
		}
		let permissions = subjects
			.into_iter()
			.map(|subject| tangram_index::permission::put::Arg {
				created_at: now,
				permissions: tg::authorization::Permission::Object(permission).into(),
				resource: id.clone().into(),
				source: tangram_index::permission::Source::Direct {
					expires_at: Some(permission_expires_at),
				},
				subject,
				time_to_touch: Some(session.server.config.object.permission_time_to_touch),
				version: None,
			})
			.collect();
		let arg = tangram_index::object::put::Arg {
			account,
			cached: false,
			checkout: None,
			children,
			id: id.clone(),
			metadata,
			permissions,
			put,
			storage: tg::object::storage::Set::NODE,
			time_to_touch: session.server.config.object.time_to_touch,
			touched_at: now,
		};
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutObject(Box::new(arg))],
		};
		self.put_object_and_index(&session.server, put_arg, arg)
			.await?;

		session
			.cache_permissions(
				id.clone().into(),
				vec![tg::authorization::Permission::Object(permission)],
				None,
				Some(permission_expires_at),
			)
			.await;
		let token = session.server.components.authorization.create_token(
			session,
			id.clone().into(),
			vec![tg::authorization::Permission::Object(permission)],
			permission_expires_at,
		)?;
		let object = tg::Referent::with_node_and_local_tokens(id.clone(), token);

		Ok(tg::object::put::Output { object })
	}

	async fn put_object_region(
		&self,
		session: &Session,
		id: &tg::object::Id,
		arg: tg::object::put::Arg,
		region: String,
	) -> tg::Result<tg::object::put::Output> {
		let client = session.get_region_session(&region).await.map_err(
			|error| tg::error!(!error, %id, region = %region, "failed to get the region client"),
		)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.clone()),
		});
		let arg = tg::object::put::Arg {
			location: Some(location.into()),
			..arg
		};
		let output = client.put_object(id, arg).await.map_err(
			|error| tg::error!(!error, %id, region = %region, "failed to put the object"),
		)?;
		Ok(output)
	}

	async fn put_object_remote(
		&self,
		session: &Session,
		id: &tg::object::Id,
		arg: tg::object::put::Arg,
		remote: String,
		region: Option<String>,
	) -> tg::Result<(tg::object::put::Output, bool)> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote)
			.await
			.map_err(
				|error| tg::error!(!error, %id, remote = %remote, "failed to get the remote client"),
			)?;
		let trusted = client.trusted();
		let arg = tg::object::put::Arg {
			location: Some(tg::Location::Local(tg::location::Local { region }).into()),
			..arg
		};
		let output = client.put_object(id, arg).await.map_err(
			|error| tg::error!(!error, %id, remote = %remote, "failed to put the object"),
		)?;
		Ok((output, trusted))
	}

	pub(crate) async fn put_object_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		id: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let id = id
			.parse::<tg::object::Id>()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the object id"))?;
		let (arg, request) = request
			.arg::<tg::object::put::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		let content_type = request
			.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
			.transpose()
			.map_err(|error| {
				tg::error!(argument, !error, "failed to parse the content type header")
			})?;
		let body = request
			.bytes()
			.await
			.map_err(|error| tg::error!(!error, "failed to read the request body"))?;
		let bytes = match content_type
			.as_ref()
			.map(|content_type| (content_type.type_(), content_type.subtype()))
		{
			Some((mime::APPLICATION, mime::JSON)) => {
				let data = serde_json::from_slice::<tg::object::Data>(&body).map_err(|error| {
					tg::error!(argument, !error, "failed to deserialize the request")
				})?;
				if data.kind() != id.kind() {
					return Err(tg::error!(
						argument,
						expected = %id.kind(),
						actual = %data.kind(),
						"invalid object kind"
					));
				}
				data.serialize()
					.map_err(|error| tg::error!(!error, "failed to serialize the object"))?
			},
			None | Some((mime::STAR, mime::STAR) | (mime::APPLICATION, mime::OCTET_STREAM)) => body,
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid content type"));
			},
		};

		let actual = tg::object::Id::new(id.kind(), &bytes);
		if id != actual {
			let error = tg::error::Data {
				message: Some("invalid object id".into()),
				values: [
					("expected".into(), id.to_string()),
					("actual".into(), actual.to_string()),
				]
				.into(),
				..Default::default()
			};
			let response = http::Response::builder()
				.status(http::StatusCode::BAD_REQUEST)
				.json(error)
				.map_err(|error| tg::error!(!error, "failed to serialize the error"))?
				.unwrap()
				.boxed_body();
			return Ok(response);
		}

		let arg = tg::object::put::Arg { bytes, ..arg };
		let output = self
			.put_object(session, &id, arg)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to put the object"))?;

		let response = http::Response::builder()
			.json(output)
			.map_err(|error| tg::error!(!error, "failed to serialize the response"))?
			.unwrap()
			.boxed_body();

		Ok(response)
	}
}

impl Component {
	pub async fn put_object_and_index(
		&self,
		server: &Server,
		object: tangram_server_core::cache::object::put::Arg,
		index: tangram_index::write::Arg,
	) -> tg::Result<()> {
		let future = self
			.put_object_and_index_inner(server, object, index)
			.boxed();
		let result = tokio::time::timeout(server.config.object.put_timeout, future)
			.await
			.map_err(|error| tg::error!(!error, "timed out putting and indexing the object"))?;
		result?;

		Ok(())
	}

	async fn put_object_and_index_inner(
		&self,
		server: &Server,
		object: tangram_server_core::cache::object::put::Arg,
		index: tangram_index::write::Arg,
	) -> tg::Result<()> {
		// Put the object and enqueue its archive and index writes in one indexer request.
		let archive = Self::object_archive_write_arg(server, std::slice::from_ref(&object));
		let put = server
			.cache
			.put_object(object)
			.map(|result| result.map_err(|error| tg::error!(!error, "failed to put the object")));
		let arg = tangram_server_core::indexer::EnqueueArg { archive, index };
		Self::put_and_enqueue(server, put, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to put and index the object"))?;

		Ok(())
	}

	pub async fn put_object_with_server(
		&self,
		server: &Server,
		arg: tangram_server_core::cache::object::put::Arg,
	) -> tg::Result<()> {
		let future = self.put_object_inner(server, arg).boxed();
		let result = tokio::time::timeout(server.config.object.put_timeout, future)
			.await
			.map_err(|error| tg::error!(!error, "timed out putting the object"))?;
		result?;

		Ok(())
	}

	async fn put_object_inner(
		&self,
		server: &Server,
		arg: tangram_server_core::cache::object::put::Arg,
	) -> tg::Result<()> {
		if server.archive.is_none() {
			return server
				.cache
				.put_object(arg)
				.await
				.map_err(|error| tg::error!(!error, "failed to put the object"));
		}
		// Put the object and enqueue its archive writes.
		let archive = Self::object_archive_write_arg(server, std::slice::from_ref(&arg));
		let put = server
			.cache
			.put_object(arg)
			.map(|result| result.map_err(|error| tg::error!(!error, "failed to put the object")));
		let arg = tangram_server_core::indexer::EnqueueArg {
			archive,
			..Default::default()
		};
		Self::put_and_enqueue(server, put, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to put and archive the object"))?;

		Ok(())
	}

	pub async fn put_object_batch_and_index(
		&self,
		server: &Server,
		objects: Vec<tangram_server_core::cache::object::put::Arg>,
		index: tangram_index::write::Arg,
	) -> tg::Result<()> {
		let future = self
			.put_object_batch_and_index_inner(server, objects, index)
			.boxed();
		let result = tokio::time::timeout(server.config.object.put_timeout, future)
			.await
			.map_err(|error| {
				tg::error!(!error, "timed out putting and indexing the object batch")
			})?;
		result?;

		Ok(())
	}

	async fn put_object_batch_and_index_inner(
		&self,
		server: &Server,
		objects: Vec<tangram_server_core::cache::object::put::Arg>,
		index: tangram_index::write::Arg,
	) -> tg::Result<()> {
		// Put the objects and enqueue their archive and index writes in one indexer request.
		let archive = Self::object_archive_write_arg(server, &objects);
		let put = server
			.cache
			.put_object_batch(objects)
			.map(|result| result.map_err(|error| tg::error!(!error, "failed to put the objects")));
		let arg = tangram_server_core::indexer::EnqueueArg { archive, index };
		Self::put_and_enqueue(server, put, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to put and index the object batch"))?;

		Ok(())
	}

	#[tracing::instrument(name = "object.put_batch", level = "debug", skip_all, fields(count = args.len(), bytes = args.iter().filter_map(|arg| arg.bytes.as_ref()).map(bytes::Bytes::len).sum::<usize>()), err(level = "debug"))]
	pub async fn put_object_batch(
		&self,
		server: &Server,
		args: Vec<tangram_server_core::cache::object::put::Arg>,
	) -> tg::Result<()> {
		let future = self.put_object_batch_inner(server, args).boxed();
		let result = tokio::time::timeout(server.config.object.put_timeout, future)
			.await
			.map_err(|error| tg::error!(!error, "timed out putting the objects"))?;
		result?;

		Ok(())
	}

	async fn put_object_batch_inner(
		&self,
		server: &Server,
		args: Vec<tangram_server_core::cache::object::put::Arg>,
	) -> tg::Result<()> {
		if server.archive.is_none() {
			return server
				.cache
				.put_object_batch(args)
				.await
				.map_err(|error| tg::error!(!error, "failed to put the objects"));
		}
		// Put the objects and enqueue their archive writes.
		let archive = Self::object_archive_write_arg(server, &args);
		let put = server
			.cache
			.put_object_batch(args)
			.map(|result| result.map_err(|error| tg::error!(!error, "failed to put the objects")));
		let arg = tangram_server_core::indexer::EnqueueArg {
			archive,
			..Default::default()
		};
		Self::put_and_enqueue(server, put, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to put and archive the objects"))?;

		Ok(())
	}

	/// Put to the cache and enqueue the archive and index writes, concurrently if the configuration puts objects concurrently, and otherwise in order.
	async fn put_and_enqueue(
		server: &Server,
		put: impl Future<Output = tg::Result<()>>,
		arg: tangram_server_core::indexer::EnqueueArg,
	) -> tg::Result<()> {
		if server.config.object.put.concurrent {
			Self::put_and_enqueue_concurrently(server, put, arg).await
		} else {
			Self::put_and_enqueue_serially(server, put, arg).await
		}
	}

	async fn put_and_enqueue_concurrently(
		server: &Server,
		put: impl Future<Output = tg::Result<()>>,
		mut arg: tangram_server_core::indexer::EnqueueArg,
	) -> tg::Result<()> {
		// Mark the object writes as not cached, because their objects' cache puts may still be in flight when the indexer applies them, and reduce each one's storage to its node, because the indexer may discard a child's write whose put never reaches the cache, and the index derives a stored subtree once every child has one.
		mark_object_writes_uncached(&mut arg.index);
		let enqueue = server.components.indexer.enqueue(server, arg);
		let (put_result, enqueue_result) = future::join(put, enqueue).await;
		put_result?;
		enqueue_result.map_err(|error| tg::error!(!error, "failed to enqueue the writes"))?;

		Ok(())
	}

	async fn put_and_enqueue_serially(
		server: &Server,
		put: impl Future<Output = tg::Result<()>>,
		mut arg: tangram_server_core::indexer::EnqueueArg,
	) -> tg::Result<()> {
		// Put to the cache, and then mark the object writes as cached, because their objects' cache puts completed.
		put.await?;
		mark_object_writes_cached(&mut arg.index);
		server
			.components
			.indexer
			.enqueue(server, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to enqueue the writes"))?;

		Ok(())
	}

	fn object_archive_write_arg(
		server: &Server,
		args: &[tangram_server_core::cache::object::put::Arg],
	) -> tangram_server_core::archive::write::Arg {
		if server.archive.is_none() {
			return tangram_server_core::archive::write::Arg::default();
		}
		let writes = args
			.iter()
			.map(|arg| tangram_server_core::archive::Write {
				object: arg.id.clone(),
				put: arg.put,
			})
			.collect();
		tangram_server_core::archive::write::Arg { writes }
	}
}

impl Component {
	pub(crate) async fn archive_object_batch(
		server: &Server,
		args: Vec<tangram_archive::object::put::Arg>,
	) -> tg::Result<()> {
		let archive = server
			.archive
			.as_ref()
			.ok_or_else(|| tg::error!("the archive is unavailable"))?;

		// Put the objects in the archive.
		let entries = args
			.iter()
			.map(|arg| (arg.id.clone(), arg.put))
			.collect::<Vec<_>>();
		archive
			.put_object_batch(args)
			.await
			.map_err(|error| tg::error!(!error, "failed to put the objects in the archive"))?;

		// Put the object cache entries.
		Self::put_object_cache_entry_batch(server, entries).await?;

		Ok(())
	}

	pub(crate) async fn put_object_cache_entry_batch(
		server: &Server,
		entries: Vec<(tg::object::Id, [u8; 16])>,
	) -> tg::Result<()> {
		let Some(config) = &server.config.object.cache else {
			return Ok(());
		};
		future::try_join_all(entries.into_iter().map(|(id, put)| {
			let arg = tangram_server_core::cache::object::cache::put::Arg {
				cache: uuid::Uuid::now_v7().into_bytes(),
				id,
				partition: rand::random_range(0..config.partition_total),
				put,
			};
			server.cache.put_object_cache_entry(arg)
		}))
		.await?;

		Ok(())
	}
}

/// Mark the object writes as cached, keeping the storage that their producers gave.
fn mark_object_writes_cached(arg: &mut tangram_index::write::Arg) {
	for write in &mut arg.writes {
		if let tangram_index::Write::PutObject(arg) = write {
			arg.cached = true;
		}
	}
}

/// Mark the object writes as not cached, and reduce each one's storage to its node, so that an uncached object write claims only its own node.
fn mark_object_writes_uncached(arg: &mut tangram_index::write::Arg) {
	for write in &mut arg.writes {
		if let tangram_index::Write::PutObject(arg) = write {
			arg.cached = false;
			arg.storage = tg::object::storage::Set::NODE;
		}
	}
}
