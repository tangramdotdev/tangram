use {super::Item, tangram_client::prelude::*};

impl Item {
	pub async fn from_referent(
		client: &tg::Client,
		referent: tg::Referent,
		ancestors: bool,
	) -> tg::Result<tg::Named<Self>> {
		let tg::Referent { node, options } = referent;
		let location = options.location.clone().map(Into::into);
		let node = match node {
			tg::referent::Node::Id(id) if id.kind().is_object() => {
				let object = id.try_into()?;
				let object = tg::Object::with_id_and_ancestors(object, &options.ancestors);
				Self::Value(object.into())
			},
			tg::referent::Node::Id(id) => match id.kind() {
				tg::id::Kind::Group => {
					let id = id.try_into()?;
					let arg = tg::group::get::Arg {
						location: location.clone(),
						..tg::group::get::Arg::default()
					};
					let group = client
						.try_get_group(&tg::group::Selector::Id(id), arg)
						.await?
						.ok_or_else(|| tg::error!("failed to find the group"))?;
					Self::Group(group)
				},
				tg::id::Kind::Organization => {
					let id = id.try_into()?;
					let arg = tg::organization::get::Arg {
						location: location.clone(),
						..tg::organization::get::Arg::default()
					};
					let organization = client
						.try_get_organization(&tg::organization::Selector::Id(id), arg)
						.await?
						.ok_or_else(|| tg::error!("failed to find the organization"))?;
					Self::Organization(organization)
				},
				tg::id::Kind::Process => {
					let id = id.try_into()?;
					let referent = tg::Referent::new(id, options.clone());
					let process = tg::Process::with_referent(referent);
					if !ancestors {
						process
							.try_load_with_instance(client)
							.await?
							.ok_or_else(|| {
								tg::error!(
									"failed to find the process, or to prove permission to it"
								)
							})?;
					}
					Self::Process(process)
				},
				tg::id::Kind::Sandbox => {
					let id = id.try_into()?;
					let referent = tg::Referent::new(id, options.clone());
					let sandbox = tg::Sandbox::with_referent(referent);
					if !ancestors {
						sandbox
							.try_load_with_instance(client)
							.await?
							.ok_or_else(|| {
								tg::error!(
									"failed to find the sandbox, or to prove permission to it"
								)
							})?;
					}
					Self::Sandbox(sandbox)
				},
				tg::id::Kind::Tag => {
					let id = id.try_into()?;
					let arg = tg::tag::get::Arg {
						location: location.clone(),
						..tg::tag::get::Arg::default()
					};
					let tag = client
						.try_get_tag(&tg::tag::Selector::Id(id), arg)
						.await?
						.ok_or_else(|| tg::error!("failed to find the tag"))?
						.into();
					Self::Tag(tag)
				},
				tg::id::Kind::User => {
					let id = id.try_into()?;
					let arg = tg::user::get::Arg {
						location,
						..tg::user::get::Arg::default()
					};
					let user = client
						.try_get_user(&tg::user::Selector::Id(id), arg)
						.await?
						.ok_or_else(|| tg::error!("failed to find the user"))?;
					Self::User(user)
				},
				tg::id::Kind::Blob
				| tg::id::Kind::Command
				| tg::id::Kind::Directory
				| tg::id::Kind::Error
				| tg::id::Kind::File
				| tg::id::Kind::Graph
				| tg::id::Kind::Symlink => unreachable!(),
				_ if ancestors => Self::Id(id),
				_ => {
					return Err(tg::error!(%id, "cannot view the node"));
				},
			},
			tg::referent::Node::Pointer(pointer) => {
				let graph = pointer.graph.clone();
				let graph = tg::Graph::with_id_and_ancestors(graph, &options.ancestors);
				Self::Value(tg::Object::from(graph).into())
			},
		};
		let item = tg::Named::new(node, options.into());

		Ok(item)
	}
}
