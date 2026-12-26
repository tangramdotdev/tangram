use {
	crate::Component,
	futures::{
		StreamExt as _, TryStreamExt as _, future,
		stream::{self, BoxStream},
	},
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_get(
		&self,
		session: &Session,
		reference: &tg::Reference,
		arg: tg::get::Arg,
	) -> tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<Option<tg::get::Output>>>>>
	{
		let resolve = tg::resolve::Arg {
			cached: arg.cached,
			checkin: arg.checkin.clone(),
			time_to_live: arg.time_to_live,
			..tg::resolve::Arg::with_reference_options(reference.options().clone())
		};
		let stream = self.try_resolve(session, reference, resolve).await?;
		let session = session.clone();
		let location = reference.options().location.clone();
		let stream = stream
			.map_ok(move |event| {
				let tg::progress::Event::Output(Some(output)) = event else {
					return stream::once(future::ok(event.map_output(|_| None))).boxed();
				};
				let referent = output.referent;
				let location = referent
					.options
					.location
					.clone()
					.map(Into::into)
					.or_else(|| location.clone());
				let node = tg::node::Arg::from(referent.clone());
				let resolved = stream::once(future::ok(tg::progress::Event::Resolved(referent)));
				let session = session.clone();
				let arg = arg.clone();
				let get = stream::once(async move {
					let output = Self::try_get_inner(&session, node, location, arg).await?;
					Ok(tg::progress::Event::Output(output))
				});
				resolved.chain(get).boxed()
			})
			.try_flatten();
		Ok(stream.boxed())
	}

	async fn try_get_inner(
		session: &Session,
		node: tg::node::Arg<tg::referent::Node>,
		location: Option<tg::location::Arg>,
		arg: tg::get::Arg,
	) -> tg::Result<Option<tg::get::Output>> {
		let tg::node::Arg {
			ancestors,
			node: edge,
		} = node;
		let tg::get::Arg {
			availability,
			cached,
			metadata,
			time_to_live,
			..
		} = arg;
		if (availability || metadata)
			&& !matches!(&edge, tg::referent::Node::Id(id) if id.kind().is_object() || id.kind() == tg::id::Kind::Process)
		{
			return Err(tg::error!(
				argument,
				"metadata and availability require an object or a process"
			));
		}
		let id = match edge {
			tg::referent::Node::Pointer(pointer) => {
				return Ok(Some(tg::get::Output::Pointer(pointer)));
			},
			tg::referent::Node::Id(id) => id,
		};
		let output = match id.kind() {
			tg::id::Kind::Grant => {
				let grant = id.try_into()?;
				let arg = tg::grant::get::Arg { location };
				session
					.try_get_grant(&grant, arg)
					.await?
					.map(tg::get::Output::Grant)
			},
			tg::id::Kind::Group => {
				let group = tg::group::Selector::Id(id.try_into()?);
				let arg = tg::group::get::Arg {
					cached,
					location,
					time_to_live,
				};
				session
					.try_get_group(&group, arg)
					.await?
					.map(tg::get::Output::Group)
			},
			tg::id::Kind::Blob
			| tg::id::Kind::Command
			| tg::id::Kind::Directory
			| tg::id::Kind::Error
			| tg::id::Kind::File
			| tg::id::Kind::Graph
			| tg::id::Kind::Symlink => {
				let object = id.try_into()?;
				let arg = tg::object::get::Arg {
					ancestors,
					availability,
					location,
					metadata,
				};
				session
					.try_get_object(&object, arg)
					.await?
					.map(tg::get::Output::Object)
			},
			tg::id::Kind::Organization => {
				let organization = tg::organization::Selector::Id(id.try_into()?);
				let arg = tg::organization::get::Arg {
					cached,
					location,
					time_to_live,
				};
				session
					.try_get_organization(&organization, arg)
					.await?
					.map(tg::get::Output::Organization)
			},
			tg::id::Kind::Process => {
				let process = id.try_into()?;
				let arg = tg::process::get::Arg {
					availability,
					location,
					metadata,
				};
				session
					.try_get_process(&process, arg)
					.await?
					.map(tg::get::Output::Process)
			},
			tg::id::Kind::Remote => {
				let remote = tg::remote::Selector::Id(id.try_into()?);
				if location.is_some() {
					return Err(tg::error!(
						argument,
						"the location option is not supported for remotes"
					));
				}
				let arg = tg::remote::get::Arg { principal: None };
				session
					.try_get_remote(&remote, arg)
					.await?
					.map(tg::get::Output::Remote)
			},
			tg::id::Kind::Runner => {
				let runner = id.try_into()?;
				let arg = tg::runner::get::Arg { location };
				session
					.try_get_runner(&runner, arg)
					.await?
					.map(tg::get::Output::Runner)
			},
			tg::id::Kind::Sandbox => {
				let sandbox = id.try_into()?;
				let arg = tg::sandbox::get::Arg {
					cached,
					location,
					time_to_live,
				};
				session
					.try_get_sandbox(&sandbox, arg)
					.await?
					.map(tg::get::Output::Sandbox)
			},
			tg::id::Kind::Secret => {
				let secret = tg::secret::Selector::Id(id.try_into()?);
				let arg = tg::secret::get::Arg {
					checksum: None,
					location,
				};
				session
					.try_get_secret(&secret, arg)
					.await?
					.map(tg::get::Output::Secret)
			},
			tg::id::Kind::Tag => {
				let tag = tg::tag::Selector::Id(id.try_into()?);
				let arg = tg::tag::get::Arg {
					cached,
					location,
					time_to_live,
				};
				session
					.try_get_tag(&tag, arg)
					.await?
					.map(tg::get::Output::Tag)
			},
			tg::id::Kind::Token => {
				let token = id.try_into()?;
				let arg = tg::token::get::Arg { location };
				session
					.try_get_token(&token, arg)
					.await?
					.map(tg::get::Output::Token)
			},
			tg::id::Kind::User => {
				let user = tg::user::Selector::Id(id.try_into()?);
				let arg = tg::user::get::Arg {
					cached,
					location,
					time_to_live,
				};
				session
					.try_get_user(&user, arg)
					.await?
					.map(tg::get::Output::User)
			},
			tg::id::Kind::Watch => {
				let watch = tg::watch::Selector::Id(id.try_into()?);
				if location.is_some() {
					return Err(tg::error!(
						argument,
						"the location option is not supported for watches"
					));
				}
				session
					.try_get_watch(&watch)
					.await?
					.map(tg::get::Output::Watch)
			},
			_ => {
				return Err(tg::error!(argument, %id, "the ID does not support retrieval"));
			},
		};
		Ok(output)
	}
}
