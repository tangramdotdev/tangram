use {
	crate::Component,
	num::ToPrimitive as _,
	std::collections::{BTreeMap, BTreeSet},
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::{Session, authorization::cache},
};

impl Component {
	pub async fn post_object_batch(
		&self,
		session: &Session,
		arg: tg::object::batch::Arg,
	) -> tg::Result<()> {
		if arg.objects.is_empty() {
			return Ok(());
		}

		let location = session.local_location(arg.location.as_ref())?;

		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				self.post_object_batch_region(session, arg, region).await?;
			},
			tg::Location::Local(_) => self.post_object_batch_local(session, arg).await?,
			tg::Location::Remote(tg::location::Remote {
				name: remote,
				region,
			}) => {
				self.post_object_batch_remote(session, arg, remote, region)
					.await?;
			},
		}

		Ok(())
	}

	async fn post_object_batch_local(
		&self,
		session: &Session,
		arg: tg::object::batch::Arg,
	) -> tg::Result<()> {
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

		// Get the permission subject.
		let mut subjects = Vec::new();
		match &session.context.principal {
			tg::Principal::Anonymous | tg::Principal::Root => (),
			principal => subjects.push(principal.try_to_subject()?),
		}
		if arg.public || matches!(session.context.principal, tg::Principal::Anonymous) {
			subjects.push(tg::authorization::Subject::Public);
		}
		// Create the cache and index args.
		let mut batch_objects = BTreeSet::new();
		let mut object_children = BTreeMap::new();

		let mut put_args = Vec::with_capacity(arg.objects.len());
		let mut put_object_args = Vec::with_capacity(arg.objects.len());
		for object in &arg.objects {
			batch_objects.insert(object.id.clone());

			// Deserialize the object.
			let data = tg::object::Data::deserialize(object.id.kind(), object.bytes.clone())
				.map_err(|error| tg::error!(!error, "failed to deserialize the object"))?;
			data.check_dependency_keys()?;

			// Get the children and check the object's limits.
			let mut children = BTreeSet::new();
			data.children(&mut children);
			tg::object::check_limits(object.bytes.len(), children.len())
				.map_err(|error| tg::error!(!error, id = %object.id, "invalid object"))?;

			// Create the cache arg.
			let length = match &data {
				tg::object::Data::Blob(blob) => Some(blob.length()),
				_ => None,
			};
			let put = uuid::Uuid::now_v7().into_bytes();
			put_args.push(tangram_server_core::cache::object::put::Arg {
				bytes: Some(object.bytes.clone()),
				checkout_pointer: None,
				id: object.id.clone(),
				length,
				put,
			});

			// Record the children.
			object_children.insert(object.id.clone(), children.clone());

			// Create the metadata.
			let metadata = tg::object::Metadata {
				node: tg::object::metadata::Node::with_data_and_size(
					&data,
					object.bytes.len().to_u64().unwrap(),
				),
				..Default::default()
			};

			// Create the arg.
			let arg = tangram_index::object::put::Arg {
				account: None,
				cached: false,
				checkout: None,
				children,
				id: object.id.clone(),
				metadata,
				permissions: Vec::new(),
				put,
				storage: tg::object::storage::Set::NODE,
				time_to_touch: session.server.config.object.time_to_touch,
				touched_at: now,
			};

			put_object_args.push(arg);
		}

		// Check each child outside the batch once.
		let resources = object_children
			.values()
			.flatten()
			.filter(|id| !batch_objects.contains(*id))
			.cloned()
			.map(tg::Id::from)
			.collect();
		let cached = session.verify_subtrees(resources).await?;

		// Determine which objects can receive subtree permissions.
		let mut subtree_objects = BTreeSet::new();
		loop {
			let mut changed = false;
			for object in &arg.objects {
				if subtree_objects.contains(&object.id) {
					continue;
				}
				let children = object_children.get(&object.id).unwrap();
				if children.iter().all(|child| {
					if batch_objects.contains(child) {
						subtree_objects.contains(child)
					} else {
						cached.contains(&tg::Id::from(child.clone()))
					}
				}) {
					subtree_objects.insert(object.id.clone());
					changed = true;
				}
			}
			if !changed {
				break;
			}
		}

		// Give each object put its permissions.
		for put_object_arg in &mut put_object_args {
			for subject in &subjects {
				let permission = if subtree_objects.contains(&put_object_arg.id) {
					tg::authorization::permission::object::Permission::Subtree
				} else {
					tg::authorization::permission::object::Permission::Node
				};
				put_object_arg
					.permissions
					.push(tangram_index::permission::put::Arg {
						created_at: now,
						permissions: tg::authorization::Permission::Object(permission).into(),
						resource: put_object_arg.id.clone().into(),
						source: tangram_index::permission::Source::Direct {
							expires_at: Some(permission_expires_at),
						},
						subject: subject.clone(),
						time_to_touch: Some(session.server.config.object.permission_time_to_touch),
						version: None,
					});
			}
		}
		let account = session
			.server
			.components
			.usage
			.usage_account(session, &session.context.principal)
			.await?;
		let mut account_objects = batch_objects.clone();
		for children in object_children.values() {
			for child in children {
				account_objects.remove(child);
			}
		}

		// Create the writes to index the objects.
		let mut writes = put_object_args
			.into_iter()
			.map(|arg| tangram_index::Write::PutObject(Box::new(arg)))
			.collect::<Vec<_>>();

		// Put the account's storage entries for the objects in the batch roots' subtrees.
		if let Some(account) = &account {
			let roots = account_objects.into_iter().collect::<Vec<_>>();
			tangram_index::usage::storage::put::put_account_objects(
				&mut writes,
				account,
				&roots,
				now,
			);
		}

		// Index the objects.
		let index_arg = tangram_index::write::Arg { writes };
		self.put_object_batch_and_index(&session.server, put_args, index_arg)
			.await?;

		// Cache the permissions.
		for object in arg.objects {
			let permission = if subtree_objects.contains(&object.id) {
				tg::authorization::permission::object::Permission::Subtree
			} else {
				tg::authorization::permission::object::Permission::Node
			};
			session
				.cache_permissions(
					cache::Arg::new(
						object.id,
						[tg::authorization::Permission::Object(permission)],
					)
					.expires_at(permission_expires_at),
				)
				.await;
		}

		Ok(())
	}

	async fn post_object_batch_region(
		&self,
		session: &Session,
		arg: tg::object::batch::Arg,
		region: String,
	) -> tg::Result<()> {
		let client = session.get_region_session(&region).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the region client"),
		)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.clone()),
		});
		let arg = tg::object::batch::Arg {
			location: Some(location.into()),
			..arg
		};
		client.post_object_batch(arg).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to post the object batch"),
		)?;
		Ok(())
	}

	async fn post_object_batch_remote(
		&self,
		session: &Session,
		arg: tg::object::batch::Arg,
		remote: String,
		region: Option<String>,
	) -> tg::Result<()> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote, "failed to get the remote client"),
			)?;

		let arg = tg::object::batch::Arg {
			location: Some(tg::Location::Local(tg::location::Local { region }).into()),
			..arg
		};
		client.post_object_batch(arg).await.map_err(
			|error| tg::error!(!error, remote = %remote, "failed to post the object batch"),
		)?;
		Ok(())
	}

	pub(crate) async fn post_object_batch_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		// Get the content type header.
		let content_type = request
			.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
			.transpose()
			.map_err(|error| {
				tg::error!(argument, !error, "failed to parse the content type header")
			})?;

		// Read the body.
		let bytes = request
			.bytes()
			.await
			.map_err(|error| tg::error!(!error, "failed to read the request body"))?;

		// Deserialize the arg.
		let arg = match content_type
			.as_ref()
			.map(|content_type| (content_type.type_(), content_type.subtype()))
		{
			Some((mime::APPLICATION, mime::JSON)) => tangram_http::request::json()
				.from_slice(&bytes)
				.map_err(|error| {
					tg::error!(argument, !error, "failed to deserialize the request")
				})?,
			None | Some((mime::STAR, mime::STAR) | (mime::APPLICATION, mime::OCTET_STREAM)) => {
				tg::object::batch::Arg::deserialize(bytes).map_err(|error| {
					tg::error!(argument, !error, "failed to deserialize the request")
				})?
			},
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid content type"));
			},
		};

		// Validate all object IDs match their bytes.
		for object in &arg.objects {
			let actual = tg::object::Id::new(object.id.kind(), &object.bytes);
			if object.id != actual {
				return Err(tg::error!(
					argument,
					expected = %object.id,
					actual = %actual,
					"invalid object id"
				));
			}
		}

		// Post the object batch.
		self.post_object_batch(session, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to post the object batch"))?;

		// Create the response.
		let response = http::Response::builder().empty().unwrap().boxed_body();

		Ok(response)
	}
}
