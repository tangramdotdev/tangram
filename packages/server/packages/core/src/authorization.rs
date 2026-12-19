use {
	crate::{Context, Server, Session},
	futures::future::BoxFuture,
	tangram_client::prelude::*,
};

#[cfg(test)]
mod tests;
mod token;

pub use tangram_index::verify::Outcome;

pub mod cache;

/// A function that creates the token for an object, if any.
pub type CreateObjectToken<'a> = dyn FnMut(
		&tg::object::Id,
		&mut tg::authorization::Tokens,
	) -> tg::Result<Option<tg::authorization::Token>>
	+ 'a;

/// The authorization component.
pub trait Component: crate::Component {
	fn create_captures<'a>(
		&'a self,
		session: &'a Session,
		resource: tg::Id,
		version: Option<String>,
		roots: Vec<tg::Referent<tg::Id>>,
		principal: tg::Principal,
		created_at: i64,
	) -> BoxFuture<'a, tg::Result<tangram_index::capture::Captures>>;

	fn create_captures_with_permissions(
		&self,
		session: &Session,
		resource: tg::Id,
		version: Option<String>,
		roots: Vec<(tg::Referent<tg::Id>, tg::authorization::permission::Set)>,
		principal: tg::Principal,
		created_at: i64,
	) -> tg::Result<tangram_index::capture::Captures>;

	fn add_permanent_token_to_object_reference<'a>(
		&'a self,
		session: &'a Session,
		reference: &'a mut tg::Reference,
		resource: &'a tg::artifact::Id,
	) -> tg::Result<()>;

	fn add_tokens_to_module_data<'a>(
		&'a self,
		module: &'a mut tg::module::Data,
		create_token: &'a mut CreateObjectToken<'_>,
	) -> tg::Result<()>;

	fn add_tokens_to_value_data<'a>(
		&'a self,
		data: &'a mut tg::value::Data,
		create_token: &'a mut CreateObjectToken<'_>,
	) -> tg::Result<()>;

	fn authorize_owner<'a>(
		&'a self,
		session: &'a Session,
		owner: Option<&'a tg::Principal>,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn authorize_token<'a>(
		&'a self,
		session: &'a Session,
		resource: &'a tg::Selector<tg::Id>,
		permissions: tg::authorization::permission::Set,
		token: &'a tg::authorization::Token,
	) -> bool;

	fn create_permanent_object_token<'a>(
		&'a self,
		session: &'a Session,
		resource: &'a tg::artifact::Id,
	) -> tg::Result<Option<tg::authorization::Token>>;

	fn create_read_token<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::Id,
	) -> tg::Result<Option<tg::authorization::Token>>;

	fn create_sync_join_token<'a>(
		&'a self,
		session: &'a Session,
		id: &'a tg::sync::Id,
	) -> tg::Result<Option<tg::authorization::Token>>;

	fn create_token_with_subject<'a>(
		&'a self,
		session: &'a Session,
		resource: tg::Id,
		permissions: Vec<tg::authorization::Permission>,
		principal: tg::Principal,
		sync: tg::sync::Id,
	) -> tg::Result<Option<tg::authorization::Token>>;

	fn create_token<'a>(
		&'a self,
		session: &'a Session,
		resource: tg::Id,
		permissions: Vec<tg::authorization::Permission>,
		expires_at: i64,
	) -> tg::Result<Option<tg::authorization::Token>>;

	fn create_token_with_sync<'a>(
		&'a self,
		session: &'a Session,
		resource: tg::Id,
		permissions: Vec<tg::authorization::Permission>,
		root: Option<tg::object::Id>,
		scope: Option<(tg::authorization::Subject, tg::sync::Id)>,
		expires_at: i64,
	) -> tg::Result<Option<tg::authorization::Token>>;

	fn try_get_sync_join_id_from_token<'a>(
		&'a self,
		session: &'a Session,
		token: &'a tg::authorization::Token,
	) -> Option<tg::sync::Id>;

	fn update_error_data_referents_for_location<'a>(
		&'a self,
		session: &'a Session,
		data: &'a mut tg::error::Data,
		location: &'a tg::Location,
		trusted: bool,
	) -> tg::Result<()>;

	fn update_process_child_referent_for_location<'a>(
		&'a self,
		session: &'a Session,
		child: &'a mut tg::process::data::Child,
		location: &'a tg::Location,
		trusted: bool,
	) -> tg::Result<()>;

	fn update_process_data_referents_for_location<'a>(
		&'a self,
		session: &'a Session,
		data: &'a mut tg::process::Data,
		location: &'a tg::Location,
		trusted: bool,
	) -> tg::Result<()>;

	fn update_tokens_and_location<'a>(
		&'a self,
		session: &'a Session,
		tokens: &'a mut tg::authorization::Tokens,
		output_location: Option<&'a mut Option<tg::Location>>,
		location: &'a tg::Location,
		trusted: bool,
	) -> tg::Result<()>;

	fn update_value_data_referents_for_location<'a>(
		&'a self,
		session: &'a Session,
		data: &'a mut tg::value::Data,
		location: &'a tg::Location,
		trusted: bool,
	) -> tg::Result<()>;

	fn verify_local_token<'a>(
		&'a self,
		session: &'a Session,
		token: &'a tg::authorization::Token,
	) -> bool;

	fn verify_token<'a>(
		&'a self,
		session: &'a Session,
		token: &'a tg::authorization::Token,
	) -> bool;
}

pub struct BatchArg<'a> {
	pub current_sync: Option<&'a tg::sync::Id>,
	pub defer_sync_errors: bool,
	pub required: Option<tg::authorization::permission::Set>,
	pub search: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct Output {
	pub expires_at: Option<i64>,
	pub outcome: Outcome,
	pub permissions: tg::authorization::permission::Set,
}

pub(crate) trait IntoResource {
	fn into_resource(self) -> tg::Selector<tg::Id>;
}

pub trait IntoAuthorizationResource {
	fn into_authorization_resource(self) -> (tg::Selector<tg::Id>, Vec<tg::authorization::Token>);
}

pub fn check_exhaustion(outputs: &[Output]) -> tg::Result<()> {
	for output in outputs {
		output.check_exhaustion()?;
	}
	Ok(())
}

impl Output {
	pub fn check_exhaustion(self) -> tg::Result<Self> {
		if self.outcome == Outcome::Exhausted {
			return Err(tangram_index::verify::search_exhausted_error(
				"the permission search exhausted",
			));
		}
		Ok(self)
	}

	pub fn into_result(self) -> tg::Result<Self> {
		match self.outcome {
			Outcome::Exhausted => Err(tangram_index::verify::search_exhausted_error(
				"the permission search exhausted",
			)),
			Outcome::Satisfied => Ok(self),
			Outcome::Unsatisfied => Err(tg::error!("unauthorized")),
		}
	}
}

impl Server {
	/// Authorize a batch whose principals have already been established by the server.
	pub async fn authorize_batch<R: IntoAuthorizationResource>(
		&self,
		context: &Context,
		args: impl IntoIterator<
			Item = (
				tg::Principal,
				R,
				tg::authorization::permission::Set,
				Option<tg::authorization::permission::Set>,
			),
		>,
		arg: BatchArg<'_>,
	) -> tg::Result<Vec<Output>> {
		let args = args
			.into_iter()
			.map(|(principal, resource, permissions, trusted)| {
				let (resource, tokens) = resource.into_authorization_resource();
				crate::verify::Arg {
					permissions,
					principal,
					resource,
					storage: crate::verify::empty_storage(permissions),
					tokens,
					trusted,
				}
			})
			.collect();
		let arg = crate::verify::VerifyBatchArg {
			args,
			current_sync: arg.current_sync,
			defer_sync_errors: arg.defer_sync_errors,
			required: arg.required,
			search: arg.search,
			subject: None,
		};
		let session = self.session(context);
		let outputs = self.components.verify.verify_batch(&session, arg).await?;
		let outputs = outputs
			.into_iter()
			.map(|output| Output {
				expires_at: output.expires_at,
				outcome: output.outcome,
				permissions: output.permissions,
			})
			.collect();
		Ok(outputs)
	}
}

impl Session {
	pub async fn authorize(
		&self,
		resource: impl IntoAuthorizationResource,
		permissions: impl Into<tg::authorization::permission::Set>,
	) -> tg::Result<Output> {
		let mut outputs = self
			.authorize_batch([(resource, permissions.into())], None)
			.await?;
		Ok(outputs.pop().unwrap())
	}

	pub async fn authorize_with_exhaustive(
		&self,
		resource: impl IntoAuthorizationResource,
		permissions: impl Into<tg::authorization::permission::Set>,
		exhaustive: bool,
	) -> tg::Result<Output> {
		let args = [(resource, permissions.into(), None)];
		let mut outputs = self
			.authorize_batch_inner(args, None, None, exhaustive)
			.await?;
		Ok(outputs.pop().unwrap())
	}

	pub async fn authorize_batch<R, I>(
		&self,
		args: I,
		current_sync: Option<&tg::sync::Id>,
	) -> tg::Result<Vec<Output>>
	where
		R: IntoAuthorizationResource,
		I: IntoIterator<Item = (R, tg::authorization::permission::Set)>,
	{
		let args = args
			.into_iter()
			.map(|(resource, permissions)| (resource, permissions, None));
		self.authorize_batch_inner(args, None, current_sync, true)
			.await
	}

	pub async fn authorize_batch_with_required<R, I>(
		&self,
		args: I,
		required: tg::authorization::permission::Set,
		current_sync: Option<&tg::sync::Id>,
	) -> tg::Result<Vec<Output>>
	where
		R: IntoAuthorizationResource,
		I: IntoIterator<Item = (R, tg::authorization::permission::Set)>,
	{
		let args = args
			.into_iter()
			.map(|(resource, permissions)| (resource, permissions, None));
		self.authorize_batch_inner(args, Some(required), current_sync, true)
			.await
	}

	pub async fn authorize_batch_with_required_with_exhaustive<R, I>(
		&self,
		args: I,
		required: tg::authorization::permission::Set,
		exhaustive: bool,
	) -> tg::Result<Vec<Output>>
	where
		R: IntoAuthorizationResource,
		I: IntoIterator<Item = (R, tg::authorization::permission::Set)>,
	{
		let args = args
			.into_iter()
			.map(|(resource, permissions)| (resource, permissions, None));
		self.authorize_batch_inner(args, Some(required), None, exhaustive)
			.await
	}

	pub async fn authorize_batch_with_required_without_search<R, I>(
		&self,
		args: I,
		required: tg::authorization::permission::Set,
		current_sync: Option<&tg::sync::Id>,
	) -> tg::Result<Vec<Output>>
	where
		R: IntoAuthorizationResource,
		I: IntoIterator<Item = (R, tg::authorization::permission::Set)>,
	{
		let args = args
			.into_iter()
			.map(|(resource, permissions)| (resource, permissions, None));
		let arg = BatchArg {
			current_sync,
			defer_sync_errors: false,
			required: Some(required),
			search: false,
		};
		self.authorize_batch_with_arg(args, arg).await
	}

	pub async fn authorize_object_read(
		&self,
		resource: impl IntoAuthorizationResource,
	) -> tg::Result<Output> {
		self.authorize_object_read_with_exhaustive(resource, true)
			.await
	}

	pub async fn authorize_object_read_with_exhaustive(
		&self,
		resource: impl IntoAuthorizationResource,
		exhaustive: bool,
	) -> tg::Result<Output> {
		let mut outputs = self
			.authorize_object_read_batch([resource], exhaustive)
			.await?;
		let output = outputs.pop().unwrap();

		Ok(output)
	}

	async fn authorize_object_read_batch<R, I>(
		&self,
		resources: I,
		exhaustive: bool,
	) -> tg::Result<Vec<Output>>
	where
		R: IntoAuthorizationResource,
		I: IntoIterator<Item = R>,
	{
		// Request the optional subtree permission while requiring the node permission.
		let mut requested = tg::authorization::permission::object::Set::empty();
		requested.insert(tg::authorization::permission::object::Set::NODE);
		requested.insert(tg::authorization::permission::object::Set::SUBTREE);
		let requested = tg::authorization::permission::Set::Object(requested);
		let required = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		);
		let args = resources
			.into_iter()
			.map(|resource| (resource, requested, None));

		self.authorize_batch_inner(args, Some(required.into()), None, exhaustive)
			.await
	}

	pub async fn authorize_with_permissions(
		&self,
		resource: impl IntoAuthorizationResource,
		requested: tg::authorization::permission::Set,
		required: tg::authorization::permission::Set,
		proven: tg::authorization::permission::Set,
		current_sync: Option<&tg::sync::Id>,
	) -> tg::Result<Output> {
		self.authorize_with_permissions_with_exhaustive(
			resource,
			requested,
			required,
			proven,
			current_sync,
			true,
		)
		.await
	}

	pub async fn authorize_with_permissions_with_exhaustive(
		&self,
		resource: impl IntoAuthorizationResource,
		requested: tg::authorization::permission::Set,
		required: tg::authorization::permission::Set,
		proven: tg::authorization::permission::Set,
		current_sync: Option<&tg::sync::Id>,
		exhaustive: bool,
	) -> tg::Result<Output> {
		let args = [(resource, requested, Some(proven))];
		let mut outputs = self
			.authorize_batch_inner(args, Some(required), current_sync, exhaustive)
			.await?;
		Ok(outputs.pop().unwrap())
	}

	async fn authorize_batch_inner<R, I>(
		&self,
		args: I,
		required: Option<tg::authorization::permission::Set>,
		current_sync: Option<&tg::sync::Id>,
		exhaustive: bool,
	) -> tg::Result<Vec<Output>>
	where
		R: IntoAuthorizationResource,
		I: IntoIterator<
			Item = (
				R,
				tg::authorization::permission::Set,
				Option<tg::authorization::permission::Set>,
			),
		>,
	{
		let arg = BatchArg {
			current_sync,
			defer_sync_errors: !exhaustive,
			required,
			search: exhaustive,
		};
		self.authorize_batch_with_arg(args, arg).await
	}

	async fn authorize_batch_with_arg<R: IntoAuthorizationResource>(
		&self,
		args: impl IntoIterator<
			Item = (
				R,
				tg::authorization::permission::Set,
				Option<tg::authorization::permission::Set>,
			),
		>,
		arg: BatchArg<'_>,
	) -> tg::Result<Vec<Output>> {
		let args = args.into_iter().map(|(resource, permissions, trusted)| {
			(
				self.context.principal.clone(),
				resource,
				permissions,
				trusted,
			)
		});
		self.server.authorize_batch(&self.context, args, arg).await
	}
}

impl IntoResource for tg::Id {
	fn into_resource(self) -> tg::Selector<tg::Id> {
		tg::Selector::Id(self)
	}
}

impl IntoResource for tg::object::Id {
	fn into_resource(self) -> tg::Selector<tg::Id> {
		tg::Selector::Id(self.into())
	}
}

impl IntoResource for tg::process::Id {
	fn into_resource(self) -> tg::Selector<tg::Id> {
		tg::Selector::Id(self.into())
	}
}

impl IntoResource for tg::sandbox::Id {
	fn into_resource(self) -> tg::Selector<tg::Id> {
		tg::Selector::Id(self.into())
	}
}

impl IntoResource for tg::artifact::Id {
	fn into_resource(self) -> tg::Selector<tg::Id> {
		tg::Selector::Id(tg::object::Id::from(self).into())
	}
}

impl<I> IntoResource for tg::Selector<I>
where
	I: Into<tg::Id>,
{
	fn into_resource(self) -> tg::Selector<tg::Id> {
		match self {
			tg::Selector::Id(id) => tg::Selector::Id(id.into()),
			tg::Selector::Specifier(specifier) => tg::Selector::Specifier(specifier),
		}
	}
}

impl<T> IntoAuthorizationResource for T
where
	T: IntoResource,
{
	fn into_authorization_resource(self) -> (tg::Selector<tg::Id>, Vec<tg::authorization::Token>) {
		(self.into_resource(), Vec::new())
	}
}

impl<T> IntoAuthorizationResource for tg::Referent<T>
where
	T: IntoResource,
{
	fn into_authorization_resource(self) -> (tg::Selector<tg::Id>, Vec<tg::authorization::Token>) {
		(
			self.node.into_resource(),
			self.options.tokens.local_authorization().to_vec(),
		)
	}
}
