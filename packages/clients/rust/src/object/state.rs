use {
	crate::prelude::*,
	std::{
		collections::{BTreeMap, BTreeSet},
		future::Future,
		sync::{Arc, RwLock},
	},
	tangram_futures::task::Shared,
};

#[cfg(test)]
mod tests;

#[derive(Clone, Debug)]
pub struct State(Arc<RwLock<Inner>>);

#[derive(derive_more::Debug)]
struct Inner {
	#[debug(ignore)]
	ancestor: Option<Arc<Ancestor>>,

	id: Option<tg::object::Id>,
	#[debug(ignore)]
	load: Option<Shared<tg::Result<Option<tg::object::Object>>>>,
	object: Option<tg::object::Object>,
	#[debug(ignore)]
	store: Option<StoreTask>,
	stored: bool,
}

pub struct Ancestor {
	id: tg::Id,
	parent: Option<Arc<Ancestor>>,
}

#[derive(Clone)]
pub(crate) struct StoreTask {
	states: Arc<Vec<State>>,
	task: Shared<tg::Result<()>>,
}

pub(crate) enum StoreTaskStatus {
	Complete,
	Pending(Vec<StoreTask>),
	Started(StoreTask),
}

impl Ancestor {
	#[must_use]
	pub fn new(id: tg::Id, parent: Option<Arc<Self>>) -> Arc<Self> {
		Arc::new(Self { id, parent })
	}

	#[must_use]
	pub fn from_ids(ids: &[tg::Id]) -> Option<Arc<Self>> {
		ids.iter()
			.fold(None, |parent, id| Some(Self::new(id.clone(), parent)))
	}

	#[must_use]
	pub fn find(self: &Arc<Self>, id: &tg::object::Id) -> Option<Arc<Self>> {
		let id = tg::Id::from(id.clone());
		let mut node = Some(self);
		while let Some(ancestor) = node {
			if ancestor.id == id {
				return Some(ancestor.clone());
			}
			node = ancestor.parent.as_ref();
		}
		None
	}

	#[must_use]
	pub fn ids(&self) -> Vec<tg::Id> {
		let mut node = Some(self);
		let mut ids = Vec::new();
		while let Some(ancestor) = node {
			ids.push(ancestor.id.clone());
			node = ancestor.parent.as_deref();
		}
		ids.reverse();
		ids
	}
}

impl State {
	#[must_use]
	pub fn new(id: Option<tg::object::Id>, object: Option<impl Into<tg::object::Object>>) -> Self {
		assert!(id.is_some() || object.is_some());
		let object = object.map(Into::into);
		let stored = id.is_some();
		Self(Arc::new(RwLock::new(Inner {
			ancestor: None,
			id,
			load: None,
			object,
			store: None,
			stored,
		})))
	}

	#[must_use]
	pub fn with_id(id: impl Into<tg::object::Id>) -> Self {
		Self::with_id_and_ancestor(id, None)
	}

	#[must_use]
	pub fn with_id_and_ancestor(
		id: impl Into<tg::object::Id>,
		ancestor: Option<Arc<Ancestor>>,
	) -> Self {
		Self(Arc::new(RwLock::new(Inner {
			ancestor,
			id: Some(id.into()),
			load: None,
			object: None,
			store: None,
			stored: true,
		})))
	}

	#[must_use]
	pub fn with_object(object: impl Into<tg::object::Object>) -> Self {
		Self(Arc::new(RwLock::new(Inner {
			ancestor: None,
			id: None,
			load: None,
			object: Some(object.into()),
			store: None,
			stored: false,
		})))
	}

	#[must_use]
	pub fn ancestor(&self) -> Option<Arc<Ancestor>> {
		self.0.read().unwrap().ancestor.clone()
	}

	pub(crate) fn set_ancestor(&self, ancestor: Option<Arc<Ancestor>>) {
		self.0.write().unwrap().ancestor = ancestor;
	}

	#[must_use]
	pub fn ancestors(&self) -> Vec<tg::Id> {
		self.ancestor()
			.as_deref()
			.map_or_else(Vec::new, Ancestor::ids)
	}

	#[must_use]
	pub fn kind(&self) -> tg::object::Kind {
		let inner = self.0.read().unwrap();
		if let Some(id) = &inner.id {
			id.kind()
		} else {
			inner.object.as_ref().unwrap().kind()
		}
	}

	#[must_use]
	pub fn id(&self) -> tg::object::Id {
		let inner = self.0.read().unwrap();
		if let Some(id) = inner.id.clone() {
			return id;
		}
		let object = inner.object.as_ref().unwrap();
		// Keep conflicting keys distinct when identifying a malformed object. Storing it will fail.
		let data = object
			.to_data()
			.without_location()
			.unwrap_or_else(|_| object.to_data());
		let bytes = data.serialize().unwrap();
		let id = tg::object::Id::new(data.kind(), &bytes);
		drop(inner);
		self.0.write().unwrap().id.replace(id.clone());
		id
	}

	#[must_use]
	pub fn object(&self) -> Option<tg::object::Object> {
		self.0.read().unwrap().object.clone()
	}

	#[must_use]
	pub fn stored(&self) -> bool {
		self.0.read().unwrap().stored
	}

	#[must_use]
	pub(crate) fn identity(&self) -> usize {
		Arc::as_ptr(&self.0).addr()
	}

	#[must_use]
	pub(crate) fn store_task(&self) -> Option<StoreTask> {
		self.0.read().unwrap().store.clone()
	}

	pub(crate) fn start_store_task<F>(states: Vec<Self>, spawn: F) -> StoreTaskStatus
	where
		F: FnOnce(Vec<Self>) -> StoreTask,
	{
		// Deduplicate the states while preserving their topological order.
		let mut identities = BTreeSet::new();
		let states = states
			.into_iter()
			.filter(|state| identities.insert(state.identity()))
			.collect::<Vec<_>>();

		// Lock the states in a deterministic order.
		let states_by_identity = states
			.iter()
			.cloned()
			.map(|state| (state.identity(), state))
			.collect::<BTreeMap<_, _>>();
		let mut inners = states_by_identity
			.values()
			.map(|state| state.0.write().unwrap())
			.collect::<Vec<_>>();

		// Wait for any overlapping store tasks before planning another batch.
		let mut pending = Vec::new();
		for inner in &inners {
			let Some(task) = &inner.store else {
				continue;
			};
			if !pending
				.iter()
				.any(|pending: &StoreTask| pending.id() == task.id())
			{
				pending.push(task.clone());
			}
		}
		if !pending.is_empty() {
			return StoreTaskStatus::Pending(pending);
		}

		// Get the states that still need to be stored.
		let identities = states_by_identity
			.values()
			.zip(&inners)
			.filter(|(_, inner)| !inner.stored)
			.map(|(state, _)| state.identity())
			.collect::<BTreeSet<_>>();
		if identities.is_empty() {
			return StoreTaskStatus::Complete;
		}
		let states = states
			.into_iter()
			.filter(|state| identities.contains(&state.identity()))
			.collect::<Vec<_>>();

		// Start the task and claim the states.
		let task = spawn(states.clone());
		for (state, inner) in states_by_identity.values().zip(&mut inners) {
			if identities.contains(&state.identity()) {
				inner.store.replace(task.clone());
			}
		}
		drop(inners);
		Self::spawn_store_task_cleanup(task.clone());

		StoreTaskStatus::Started(task)
	}

	fn spawn_store_task_cleanup(mut task: StoreTask) {
		task.detach();
		tokio::spawn(async move {
			task.task.wait().await.ok();
			task.clear();
		});
	}

	pub(crate) fn finish_store(&self) {
		let mut inner = self.0.write().unwrap();

		inner.stored = true;
	}

	pub fn set_id(&self, id: tg::object::Id) {
		self.0.write().unwrap().id.replace(id);
	}

	pub fn set_stored(&self, stored: bool) {
		self.0.write().unwrap().stored = stored;
	}

	pub fn set_object(&self, object: impl Into<tg::object::Object>) {
		self.0.write().unwrap().object.replace(object.into());
	}

	#[must_use]
	pub fn try_get_id(&self) -> Option<tg::object::Id> {
		self.0.read().unwrap().id.clone()
	}

	pub fn unload(&self) {
		let mut inner = self.0.write().unwrap();
		if inner.stored {
			inner.object.take();
		}
	}

	pub async fn load(&self) -> tg::Result<tg::object::Object> {
		let instance = tg::instance()?;
		self.load_with_instance(instance).await
	}

	pub async fn load_with_instance<I>(&self, instance: &I) -> tg::Result<tg::object::Object>
	where
		I: tg::Instance,
	{
		self.load_with_arg_with_instance(instance, tg::object::get::Arg::default())
			.await
	}

	pub async fn load_with_arg(&self, arg: tg::object::get::Arg) -> tg::Result<tg::object::Object> {
		let instance = tg::instance()?;
		self.load_with_arg_with_instance(instance, arg).await
	}

	pub async fn load_with_arg_with_instance<I>(
		&self,
		instance: &I,
		arg: tg::object::get::Arg,
	) -> tg::Result<tg::object::Object>
	where
		I: tg::Instance,
	{
		self.try_load_with_arg_with_instance(instance, arg)
			.await?
			.ok_or_else(|| tg::error!("failed to load the object"))
	}

	pub async fn try_load(&self) -> tg::Result<Option<tg::object::Object>> {
		let instance = tg::instance()?;
		self.try_load_with_instance(instance).await
	}

	pub async fn try_load_with_instance<I>(
		&self,
		instance: &I,
	) -> tg::Result<Option<tg::object::Object>>
	where
		I: tg::Instance,
	{
		self.try_load_with_arg_with_instance(instance, tg::object::get::Arg::default())
			.await
	}

	pub async fn try_load_with_arg(
		&self,
		arg: tg::object::get::Arg,
	) -> tg::Result<Option<tg::object::Object>> {
		let instance = tg::instance()?;
		self.try_load_with_arg_with_instance(instance, arg).await
	}

	pub async fn try_load_with_arg_with_instance<I>(
		&self,
		instance: &I,
		arg: tg::object::get::Arg,
	) -> tg::Result<Option<tg::object::Object>>
	where
		I: tg::Instance,
	{
		// Get or start the load task.
		let (spawned, task) = {
			let mut inner = self.0.write().unwrap();
			if let Some(object) = inner.object.clone() {
				return Ok(Some(object));
			}
			if let Some(task) = &inner.load {
				(false, task.clone())
			} else {
				let id = inner.id.clone().unwrap();
				let instance = instance.clone();
				let state = self.clone();
				let task =
					Shared::spawn(move |_| async move { state.load_task(instance, id, arg).await });
				inner.load.replace(task.clone());
				(true, task)
			}
		};
		if spawned {
			self.spawn_load_task_cleanup(task.clone());
		}

		// Wait for the task.
		let task_id = task.id();
		let result = task
			.wait()
			.await
			.map_err(|error| tg::error!(!error, "the load task panicked"))
			.and_then(|result| result);
		self.clear_load_task(task_id);

		result
	}

	async fn load_task<I>(
		&self,
		instance: I,
		id: tg::object::Id,
		mut arg: tg::object::get::Arg,
	) -> tg::Result<Option<tg::object::Object>>
	where
		I: tg::Instance,
	{
		// Load the object.
		if arg.ancestors.is_empty() {
			arg.ancestors = self.ancestors();
		}
		let Some(output) = instance.try_get_object(&id, arg).await? else {
			return Ok(None);
		};

		let object = self.load_output(output)?;
		Ok(Some(object))
	}

	/// Populate this object and its child ancestry from an existing get response.
	pub fn load_output(&self, output: tg::object::get::Output) -> tg::Result<tg::object::Object> {
		let data = tg::object::Data::deserialize(self.id().kind(), output.bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the data"))?;
		let object = self.decode(data)?;

		self.0.write().unwrap().object.replace(object.clone());

		Ok(object)
	}

	pub fn decode(&self, data: tg::object::Data) -> tg::Result<tg::object::Object> {
		let object = tg::object::Object::try_from_data(data)?;
		let ancestor = Ancestor::new(self.id().into(), self.ancestor());
		for child in object.children() {
			child.state().set_ancestor(Some(ancestor.clone()));
		}
		Ok(object)
	}

	fn spawn_load_task_cleanup(&self, mut task: Shared<tg::Result<Option<tg::object::Object>>>) {
		let state = self.clone();
		let task_id = task.id();
		task.detach();
		tokio::spawn(async move {
			task.wait().await.ok();
			state.clear_load_task(task_id);
		});
	}

	fn clear_load_task(&self, task_id: tokio::task::Id) {
		let mut inner = self.0.write().unwrap();
		if inner.load.as_ref().is_some_and(|load| load.id() == task_id) {
			inner.load.take();
		}
	}

	pub async fn children(&self) -> tg::Result<Vec<tg::Object>> {
		let instance = tg::instance()?;
		self.children_with_instance(instance).await
	}

	pub async fn children_with_instance<I>(&self, instance: &I) -> tg::Result<Vec<tg::Object>>
	where
		I: tg::Instance,
	{
		let object = self.load_with_instance(instance).await?;
		let children = object.children();
		Ok(children)
	}
}

impl StoreTask {
	pub(crate) fn spawn<F, Fut>(states: Vec<State>, f: F) -> Self
	where
		F: FnOnce(Vec<State>) -> Fut,
		Fut: Future<Output = tg::Result<()>> + Send + 'static,
	{
		let task_states = states.clone();
		let task = Shared::spawn(move |_| f(task_states));
		let states = Arc::new(states);

		Self { states, task }
	}

	pub(crate) async fn wait(&self) -> tg::Result<()> {
		let result = self
			.task
			.wait()
			.await
			.map_err(|error| tg::error!(!error, "the store task panicked"))
			.and_then(|result| result);
		self.clear();

		result
	}

	fn detach(&mut self) {
		self.task.detach();
	}

	pub(crate) fn id(&self) -> tokio::task::Id {
		self.task.id()
	}

	fn clear(&self) {
		let task_id = self.id();
		for state in self.states.iter() {
			let mut inner = state.0.write().unwrap();
			if inner
				.store
				.as_ref()
				.is_some_and(|store| store.id() == task_id)
			{
				inner.store.take();
			}
		}
	}
}
