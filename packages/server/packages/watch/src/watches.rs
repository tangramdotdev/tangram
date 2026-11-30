use {
	crate::watch::Watch,
	std::{
		collections::{BTreeSet, HashMap},
		path::{Path, PathBuf},
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
	tangram_server_core::watch::Key,
};

#[derive(Default)]
pub struct Watches(Mutex<State>);

#[derive(Default)]
struct State {
	ids: HashMap<tg::watch::Id, Arc<Watch>, tg::id::BuildHasher>,
	keys: HashMap<Key, tg::watch::Id, fnv::FnvBuildHasher>,
	paths: HashMap<(tg::Principal, PathBuf), BTreeSet<tg::watch::Id>, fnv::FnvBuildHasher>,
}

impl Watches {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	#[must_use]
	pub fn all(&self) -> Vec<Arc<Watch>> {
		let state = self.0.lock().unwrap();
		state.ids.values().cloned().collect()
	}

	pub fn clear(&self) {
		let watches = {
			let mut state = self.0.lock().unwrap();
			state.keys.clear();
			state.paths.clear();
			std::mem::take(&mut state.ids)
		};
		drop(watches);
	}

	#[must_use]
	pub fn get(&self, id: &tg::watch::Id) -> Option<Arc<Watch>> {
		let state = self.0.lock().unwrap();
		state.ids.get(id).cloned()
	}

	#[must_use]
	pub fn get_by_key(&self, key: &Key) -> Option<Arc<Watch>> {
		let state = self.0.lock().unwrap();
		let id = state.keys.get(key)?;
		state.ids.get(id).cloned()
	}

	#[must_use]
	pub fn get_by_path(&self, principal: &tg::Principal, path: &Path) -> Vec<Arc<Watch>> {
		let state = self.0.lock().unwrap();
		let Some(ids) = state.paths.get(&(principal.clone(), path.to_owned())) else {
			return Vec::new();
		};
		ids.iter()
			.filter_map(|id| state.ids.get(id).cloned())
			.collect()
	}

	#[must_use]
	pub fn list(&self, principal: &tg::Principal, path: Option<&Path>) -> Vec<tg::watch::Data> {
		let state = self.0.lock().unwrap();
		if let Some(path) = path {
			let Some(ids) = state.paths.get(&(principal.clone(), path.to_owned())) else {
				return Vec::new();
			};
			ids.iter()
				.filter_map(|id| state.ids.get(id).map(|watch| watch.data()))
				.collect()
		} else {
			state
				.ids
				.values()
				.filter(|watch| watch.principal() == principal)
				.map(|watch| watch.data())
				.collect()
		}
	}

	pub fn remove(&self, id: &tg::watch::Id) -> Option<Arc<Watch>> {
		let mut state = self.0.lock().unwrap();
		Self::remove_inner(&mut state, id)
	}

	pub fn remove_by_path(&self, principal: &tg::Principal, path: &Path) -> Vec<Arc<Watch>> {
		let mut state = self.0.lock().unwrap();
		let ids = state
			.paths
			.remove(&(principal.clone(), path.to_owned()))
			.unwrap_or_default();
		ids.into_iter()
			.filter_map(|id| {
				let watch = state.ids.remove(&id)?;
				state.keys.remove(watch.key());
				Some(watch)
			})
			.collect()
	}

	pub fn remove_if_id(&self, key: &Key, id: &tg::watch::Id) -> Option<Arc<Watch>> {
		let mut state = self.0.lock().unwrap();
		if state.keys.get(key) != Some(id) {
			return None;
		}
		Self::remove_inner(&mut state, id)
	}

	pub fn try_insert_vacant_with(
		&self,
		key: Key,
		create: impl FnOnce(Key) -> Arc<Watch>,
	) -> Result<(), ()> {
		let mut state = self.0.lock().unwrap();
		if state.keys.contains_key(&key) {
			return Err(());
		}
		let watch = create(key);
		let id = watch.id().clone();
		let key = watch.key().clone();
		let path_key = (key.principal.clone(), key.path.clone());
		state.keys.insert(key, id.clone());
		state.paths.entry(path_key).or_default().insert(id.clone());
		state.ids.insert(id, watch);

		Ok(())
	}

	fn remove_inner(state: &mut State, id: &tg::watch::Id) -> Option<Arc<Watch>> {
		let watch = state.ids.remove(id)?;
		let key = watch.key();
		state.keys.remove(key);
		let path_key = (key.principal.clone(), key.path.clone());
		if let Some(ids) = state.paths.get_mut(&path_key) {
			ids.remove(id);
			if ids.is_empty() {
				state.paths.remove(&path_key);
			}
		}

		Some(watch)
	}
}
