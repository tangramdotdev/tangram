use {
	crate::{
		Server, Session,
		authorization::{IntoResource, Outcome},
		context::Origin,
	},
	futures::future::BoxFuture,
	std::collections::BTreeSet,
	tangram_client::{
		authorization::{Subject, permission::Set},
		prelude::*,
	},
	tangram_futures::task::Task,
};

#[cfg(test)]
mod tests;

#[derive(Clone, Debug)]
pub struct Arg {
	pub ancestors: Vec<tg::Id>,
	pub current_sync: Option<tg::sync::Key>,
	pub ignore_sync_errors: bool,
	pub optional: Option<Set>,
	pub required: Option<Set>,
	pub resource: tg::Selector<tg::Id>,
	pub search: bool,
	pub storage: Option<tg::storage::Set>,
	pub syncs: bool,
}

#[derive(Clone, Debug)]
pub struct Output {
	pub expires_at: Option<i64>,
	pub outcome: Outcome,
	pub permissions: Set,
	pub storage: tg::storage::Set,
	pub syncs: Vec<Sync>,
}

#[derive(Clone, Debug)]
pub struct Sync {
	pub expires_at: i64,
	pub permissions: Set,
	pub root: Option<tg::object::Id>,
	pub subject: Subject,
	pub sync: tg::sync::Key,
}

pub trait Component: crate::Component {
	fn start_cache(&self, server: &Server) -> Option<Task<()>>;
	fn close_cache(&self);
	fn cache_dependency_permissions(
		&self,
		principal: &tg::Principal,
		dependencies: &[tg::artifact::Id],
		expires_at: i64,
		now: i64,
	);
	fn cache_permissions(
		&self,
		key: tangram_cache::permission::Key,
		entry: tangram_cache::permission::Entry,
		parent: Option<tg::object::Id>,
		now: i64,
	) -> BoxFuture<'_, ()>;
	fn object_ancestors(
		&self,
		server: &Server,
		principal: &tg::Principal,
		id: &tg::object::Id,
	) -> Vec<tg::Id>;
	fn evict_permissions(&self, principal: tg::Principal) -> BoxFuture<'_, ()>;
	fn verify_batch<'a>(
		&'a self,
		session: &'a Session,
		args: Vec<(Subject, Arg)>,
	) -> BoxFuture<'a, tg::Result<Vec<Output>>>;
}

pub fn check_exhaustion(outputs: &[Output]) -> tg::Result<()> {
	for output in outputs {
		if output.outcome == Outcome::Exhausted {
			return Err(tangram_index::verify::search_exhausted_error(
				"the permission search exhausted",
			));
		}
	}
	Ok(())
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

impl Arg {
	#[must_use]
	pub fn new(resource: impl IntoResource) -> Self {
		let resource = resource.into_resource();
		Self {
			ancestors: resource.ancestors,
			current_sync: None,
			ignore_sync_errors: false,
			optional: None,
			required: None,
			resource: resource.node,
			search: true,
			storage: None,
			syncs: true,
		}
	}

	#[must_use]
	pub fn object_read(resource: impl IntoResource) -> Self {
		use tg::authorization::{Permission, permission::object::Permission as Object};
		Self::new(resource)
			.required(Permission::Object(Object::Node))
			.optional(Permission::Object(Object::Subtree))
	}

	#[must_use]
	pub fn ancestors(mut self, ancestors: Vec<tg::Id>) -> Self {
		self.ancestors = ancestors;
		self
	}

	#[must_use]
	pub fn current_sync(mut self, sync: Option<&tg::sync::Key>) -> Self {
		self.current_sync = sync.cloned();
		self
	}

	#[must_use]
	pub fn ignore_sync_errors(mut self, ignore_sync_errors: bool) -> Self {
		self.ignore_sync_errors = ignore_sync_errors;
		self
	}

	#[must_use]
	pub fn optional(mut self, permissions: impl Into<Set>) -> Self {
		self.optional = Some(permissions.into());
		self
	}

	#[must_use]
	pub fn required(mut self, permissions: impl Into<Set>) -> Self {
		self.required = Some(permissions.into());
		self
	}

	#[must_use]
	pub fn search(mut self, search: bool) -> Self {
		self.search = search;
		self
	}

	#[must_use]
	pub fn storage(mut self, storage: tg::storage::Set) -> Self {
		self.storage = Some(storage);
		self
	}

	#[must_use]
	pub fn syncs(mut self, syncs: bool) -> Self {
		self.syncs = syncs;
		self
	}
}

impl Output {
	/// Create an output from permissions that the caller has already proven.
	#[must_use]
	pub fn with_permissions(permissions: Set) -> Self {
		Self {
			expires_at: None,
			outcome: Outcome::Satisfied,
			permissions,
			storage: empty_storage(permissions),
			syncs: Vec::new(),
		}
	}

	pub fn check_exhaustion(self) -> tg::Result<Self> {
		check_exhaustion(std::slice::from_ref(&self))?;
		Ok(self)
	}

	pub fn into_result(self) -> tg::Result<Self> {
		let output = self.check_exhaustion()?;
		if output.outcome != Outcome::Satisfied {
			return Err(tg::error!("unauthorized"));
		}
		Ok(output)
	}
}

impl Sync {
	#[must_use]
	pub fn to_cache(&self) -> tangram_cache::permission::Sync {
		tangram_cache::permission::Sync {
			nonce: self.sync.nonce,
			principal: self.sync.principal.clone(),
			root: self.root.clone(),
			subject: self.subject.clone(),
		}
	}
}

impl Server {
	pub async fn verify(&self, origin: Origin, subject: Subject, arg: Arg) -> tg::Result<Output> {
		let mut outputs = self.verify_batch(origin, [(subject, arg)]).await?;
		Ok(outputs.pop().unwrap())
	}

	pub async fn verify_batch(
		&self,
		origin: Origin,
		args: impl IntoIterator<Item = (Subject, Arg)>,
	) -> tg::Result<Vec<Output>> {
		let context = crate::Context {
			origin,
			principal: tg::Principal::Anonymous,
			..crate::Context::root()
		};
		let session = self.session(&context);
		self.components
			.verify
			.verify_batch(&session, args.into_iter().collect())
			.await
	}
}

impl Session {
	/// Whether this caller shares the physical store with other sandboxes.
	#[must_use]
	pub fn has_physical_store_access(&self) -> bool {
		self.server.checkouts_enabled()
			&& self.server.config.vfs.is_none()
			&& matches!(
				self.context.principal,
				tg::Principal::Process(_) | tg::Principal::Sandbox(_)
			)
	}

	pub async fn verify(&self, arg: Arg) -> tg::Result<Output> {
		let mut outputs = self.verify_batch([arg]).await?;
		Ok(outputs.pop().unwrap())
	}

	pub async fn verify_batch(
		&self,
		args: impl IntoIterator<Item = Arg>,
	) -> tg::Result<Vec<Output>> {
		let subject = self.context.principal.to_subject();
		let args = args.into_iter().map(|arg| (subject.clone(), arg)).collect();
		self.server.components.verify.verify_batch(self, args).await
	}

	pub async fn verify_subtrees(
		&self,
		resources: BTreeSet<tg::Id>,
	) -> tg::Result<BTreeSet<tg::Id>> {
		let args = resources.iter().map(|resource| {
			let permission = if resource.kind() == tg::id::Kind::Process {
				tg::authorization::Permission::Process(
					tg::authorization::permission::process::Permission::Subtree,
				)
			} else {
				tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				)
			};
			Arg::new(resource.clone())
				.optional(permission)
				.search(false)
				.syncs(false)
		});
		let outputs = self.verify_batch(args).await?;
		let subtrees = resources
			.into_iter()
			.zip(outputs)
			.filter_map(|(id, output)| (!output.permissions.is_empty()).then_some(id))
			.collect();
		Ok(subtrees)
	}
}
