use {
	crate::{
		Session,
		authorization::{IntoAuthorizationResource, Outcome},
	},
	futures::future::BoxFuture,
	tangram_client::prelude::*,
};

pub struct Arg {
	pub permissions: tg::authorization::permission::Set,
	pub resource: tg::Selector<tg::Id>,
	pub storage: tg::storage::Set,
	pub tokens: Vec<tg::authorization::Token>,
	pub trusted: Option<tg::authorization::permission::Set>,
}

pub struct VerifyBatchArg<'a> {
	pub args: Vec<Arg>,
	pub current_sync: Option<&'a tg::sync::Id>,
	pub defer_sync_errors: bool,
	pub required: Option<tg::authorization::permission::Set>,
	pub search: bool,
	pub subject: Option<tg::authorization::Subject>,
}

#[derive(Clone, Debug)]
pub struct ProvenSync {
	pub expires_at: i64,
	pub root: tg::object::Id,
	pub subject: tg::authorization::Subject,
	pub sync: tg::sync::Id,
}

#[derive(Clone, Debug)]
pub struct Output {
	pub expires_at: Option<i64>,
	pub outcome: Outcome,
	pub permissions: tg::authorization::permission::Set,
	pub storage: tg::storage::Set,
	pub syncs: Vec<ProvenSync>,
}

/// The verify component.
pub trait Component: crate::Component {
	fn verify_batch<'a>(
		&'a self,
		session: &'a Session,
		arg: VerifyBatchArg<'a>,
	) -> BoxFuture<'a, tg::Result<Vec<Output>>>;
}

#[must_use]
pub fn empty_storage(permissions: tg::authorization::permission::Set) -> tg::storage::Set {
	match permissions {
		tg::authorization::permission::Set::Process(_) => {
			tg::storage::Set::Process(tg::process::storage::Set::empty())
		},
		_ => tg::storage::Set::Object(tg::object::storage::Set::empty()),
	}
}

impl Output {
	pub fn check_exhaustion(self) -> tg::Result<Self> {
		if self.outcome == Outcome::Exhausted {
			return Err(tangram_index::verify::search_exhausted_error(
				"the verification search exhausted",
			));
		}
		Ok(self)
	}

	pub fn check_authorization_exhaustion(self) -> tg::Result<Self> {
		if self.outcome == Outcome::Exhausted {
			return Err(tangram_index::verify::search_exhausted_error(
				"the authorization search exhausted",
			));
		}
		Ok(self)
	}
}

impl Session {
	pub async fn verify(
		&self,
		resource: impl IntoAuthorizationResource,
		permissions: tg::authorization::permission::Set,
		storage: tg::storage::Set,
		current_sync: Option<&tg::sync::Id>,
	) -> tg::Result<Output> {
		let args = [(resource, permissions, None, storage)];
		let mut outputs = self.verify_batch_inner(args, None, current_sync).await?;
		Ok(outputs.pop().unwrap())
	}

	pub async fn verify_with_exhaustive(
		&self,
		resource: impl IntoAuthorizationResource,
		permissions: tg::authorization::permission::Set,
		storage: tg::storage::Set,
		exhaustive: bool,
	) -> tg::Result<Output> {
		let args = [(resource, permissions, None, storage)];
		let mut outputs = self
			.verify_batch_inner_with_subject(args, None, None, None, exhaustive, !exhaustive)
			.await?;
		Ok(outputs.pop().unwrap())
	}

	pub async fn verify_object_read_with_exhaustive(
		&self,
		resource: impl IntoAuthorizationResource,
		exhaustive: bool,
	) -> tg::Result<Output> {
		let mut requested = tg::authorization::permission::object::Set::empty();
		requested.insert(tg::authorization::permission::object::Set::NODE);
		requested.insert(tg::authorization::permission::object::Set::SUBTREE);
		let requested = tg::authorization::permission::Set::Object(requested);
		let required = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		);
		let storage = empty_storage(requested);
		let args = [(resource, requested, None, storage)];
		let mut outputs = self
			.verify_batch_inner_with_subject(
				args,
				Some(required.into()),
				None,
				None,
				exhaustive,
				!exhaustive,
			)
			.await?;
		Ok(outputs.pop().unwrap())
	}

	pub async fn verify_with_subject(
		&self,
		resource: impl IntoAuthorizationResource,
		requested: tg::authorization::permission::Set,
		required: tg::authorization::permission::Set,
		storage: tg::storage::Set,
		subject: tg::authorization::Subject,
	) -> tg::Result<Output> {
		let mut outputs = self
			.verify_batch_inner_with_subject(
				[(resource, requested, None, storage)],
				Some(required),
				Some(subject),
				None,
				true,
				false,
			)
			.await?;
		Ok(outputs.pop().unwrap())
	}

	pub async fn verify_batch_with_subject_without_search<R, I>(
		&self,
		args: I,
		required: tg::authorization::permission::Set,
		subject: tg::authorization::Subject,
	) -> tg::Result<Vec<Output>>
	where
		R: IntoAuthorizationResource,
		I: IntoIterator<Item = (R, tg::authorization::permission::Set, tg::storage::Set)>,
	{
		let args = args
			.into_iter()
			.map(|(resource, permissions, storage)| (resource, permissions, None, storage));
		self.verify_batch_inner_with_subject(
			args,
			Some(required),
			Some(subject),
			None,
			false,
			false,
		)
		.await
	}

	pub async fn verify_batch<R, I>(&self, args: I) -> tg::Result<Vec<Output>>
	where
		R: IntoAuthorizationResource,
		I: IntoIterator<Item = (R, tg::authorization::permission::Set, tg::storage::Set)>,
	{
		let args = args.into_iter().collect::<Vec<_>>();

		let args = args
			.into_iter()
			.map(|(resource, permissions, storage)| (resource, permissions, None, storage));
		let outputs = self.verify_batch_inner(args, None, None).await?;
		Ok(outputs)
	}

	pub(crate) async fn verify_batch_with_required<R, I>(
		&self,
		args: I,
		required: tg::authorization::permission::Set,
		current_sync: Option<&tg::sync::Id>,
	) -> tg::Result<Vec<Output>>
	where
		R: IntoAuthorizationResource,
		I: IntoIterator<Item = (R, tg::authorization::permission::Set, tg::storage::Set)>,
	{
		let args = args
			.into_iter()
			.map(|(resource, permissions, storage)| (resource, permissions, None, storage));
		self.verify_batch_inner(args, Some(required), current_sync)
			.await
	}

	pub async fn verify_batch_inner<R, I>(
		&self,
		args: I,
		required: Option<tg::authorization::permission::Set>,
		current_sync: Option<&tg::sync::Id>,
	) -> tg::Result<Vec<Output>>
	where
		R: IntoAuthorizationResource,
		I: IntoIterator<
			Item = (
				R,
				tg::authorization::permission::Set,
				Option<tg::authorization::permission::Set>,
				tg::storage::Set,
			),
		>,
	{
		self.verify_batch_inner_with_subject(args, required, None, current_sync, true, false)
			.await
	}

	pub(crate) async fn verify_batch_inner_with_subject<R, I>(
		&self,
		args: I,
		required: Option<tg::authorization::permission::Set>,
		subject: Option<tg::authorization::Subject>,
		current_sync: Option<&tg::sync::Id>,
		search: bool,
		defer_sync_errors: bool,
	) -> tg::Result<Vec<Output>>
	where
		R: IntoAuthorizationResource,
		I: IntoIterator<
			Item = (
				R,
				tg::authorization::permission::Set,
				Option<tg::authorization::permission::Set>,
				tg::storage::Set,
			),
		>,
	{
		let args = args
			.into_iter()
			.map(|(resource, permissions, trusted, storage)| {
				let (resource, tokens) = resource.into_authorization_resource();
				Arg {
					permissions,
					resource,
					storage,
					tokens,
					trusted,
				}
			})
			.collect::<Vec<_>>();
		let arg = VerifyBatchArg {
			args,
			current_sync,
			defer_sync_errors,
			required,
			search,
			subject,
		};
		self.server.components.verify.verify_batch(self, arg).await
	}
}
