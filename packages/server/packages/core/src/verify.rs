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
	tangram_index::prelude::*,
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
	pub resolve_principals: bool,
	pub resolve_syncs: bool,
	pub resource: tg::Selector<tg::Id>,
	pub search: bool,
	pub searches: Option<crate::config::PermissionSearchPhases>,
	pub storage: Option<tg::storage::Set>,
}

#[derive(Clone, Debug)]
pub struct Output {
	pub conditions: Vec<Condition>,
	pub expires_at: Option<i64>,
	pub outcome: Outcome,
	pub permissions: Set,
	pub storage: tg::storage::Set,
}

#[derive(Clone, Debug)]
pub struct Condition {
	pub expires_at: i64,
	pub permissions: Set,
	pub root: Option<tg::object::Id>,
	pub subject: Subject,
	pub sync: Option<tg::sync::Key>,
}

pub trait Component: crate::Component {
	fn start_cache(&self, server: &Server) -> Option<Task<()>>;
	fn close_cache(&self);
	fn near_cache_permissions(
		&self,
		principal: &tg::Principal,
		resources: &[tg::Id],
		entry: &tangram_cache::permission::Entry,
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

	/// Wait until every permission that this server cached before the call is visible to the other servers.
	fn flush_permissions(&self) -> BoxFuture<'_, ()>;

	fn verify_batch<'a>(
		&'a self,
		session: &'a Session,
		args: Vec<(Subject, Arg)>,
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
			resolve_principals: true,
			resolve_syncs: true,
			resource: resource.node,
			search: true,
			searches: None,
			storage: None,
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

	/// Override the configured permission searches.
	#[must_use]
	pub fn searches(mut self, searches: crate::config::PermissionSearchPhases) -> Self {
		self.searches = Some(searches);
		self
	}

	#[must_use]
	pub fn storage(mut self, storage: tg::storage::Set) -> Self {
		self.storage = Some(storage);
		self
	}

	/// Follow conditions that depend on another principal's permissions.
	#[must_use]
	pub fn resolve_principals(mut self, resolve_principals: bool) -> Self {
		self.resolve_principals = resolve_principals;
		self
	}

	/// Consult live syncs to resolve conditional permissions and storage.
	#[must_use]
	pub fn resolve_syncs(mut self, resolve_syncs: bool) -> Self {
		self.resolve_syncs = resolve_syncs;
		self
	}
}

impl Output {
	/// Create an output from permissions that the caller has already proven.
	#[must_use]
	pub fn with_permissions(permissions: Set) -> Self {
		Self {
			conditions: Vec::new(),
			expires_at: None,
			outcome: Outcome::Satisfied,
			permissions,
			storage: empty_storage(permissions),
		}
	}

	/// Return an error if the requirements are not satisfied, which does not reveal whether the search was exhausted.
	pub fn into_result(self) -> tg::Result<Self> {
		if self.outcome != Outcome::Satisfied {
			return Err(tg::error!(unauthorized, "unauthorized"));
		}
		Ok(self)
	}
}

impl Condition {
	#[must_use]
	pub fn to_cache(&self) -> tangram_cache::permission::Condition {
		tangram_cache::permission::Condition {
			root: self.root.clone(),
			subject: self.subject.clone(),
			sync: self.sync.clone(),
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

	/// Verify the permissions that an operation on a node requires. Return none if the caller cannot see the node, or if the arg disables the search, and an error if the caller can see the node but may not perform the operation.
	pub async fn try_authorize(&self, arg: Arg) -> tg::Result<Option<Output>> {
		// Verify the required permissions.
		let output = self.verify(arg.clone()).await?;
		if output.outcome == Outcome::Satisfied {
			return Ok(Some(output));
		}

		// Reveal that the operation is unauthorized only to a caller that can see the node.
		if !arg.search || !self.is_visible(arg).await? {
			return Ok(None);
		}

		Err(tg::error!(unauthorized, "unauthorized"))
	}

	/// Determine whether the caller can see the arg's node, which requires permission to read it, or for a named node, that a list shows it to the caller.
	pub async fn is_visible(&self, arg: Arg) -> tg::Result<bool> {
		let tg::Selector::Id(id) = arg.resource.clone() else {
			return Err(tg::error!("expected an ID"));
		};

		// Verify the permission to read the node.
		let permission = tangram_server_grant_common::read_permission_for_resource(&id)?;
		let arg = Arg {
			optional: None,
			required: Some(permission.into()),
			storage: None,
			..arg
		};
		let output = self.verify(arg).await?;
		if output.outcome == Outcome::Satisfied {
			return Ok(true);
		}

		// Check the visibility of a named node in the index.
		if matches!(id.kind(), tg::id::Kind::Process | tg::id::Kind::Sandbox) {
			return Ok(false);
		}
		let visible = self
			.server
			.index
			.visible(std::slice::from_ref(&id), &self.context.principal)
			.await?
			.pop()
			.unwrap();

		Ok(visible)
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
				.resolve_syncs(false)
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
