use {
	crate::{Key, Watch},
	std::{
		collections::{BTreeSet, HashMap},
		path::{Path, PathBuf},
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
};

#[derive(Default)]
pub struct Watches(Mutex<State>);

#[derive(Default)]
struct State {
	by_id: HashMap<tg::watch::Id, Arc<Watch>, tg::id::BuildHasher>,
	by_key: HashMap<Key, tg::watch::Id, fnv::FnvBuildHasher>,
	by_path: HashMap<(tg::Principal, PathBuf), BTreeSet<tg::watch::Id>, fnv::FnvBuildHasher>,
}

impl Watches {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	#[must_use]
	pub fn all(&self) -> Vec<Arc<Watch>> {
		let state = self.0.lock().unwrap();
		state.by_id.values().cloned().collect()
	}

	pub fn clear(&self) {
		let watches = {
			let mut state = self.0.lock().unwrap();
			state.by_key.clear();
			state.by_path.clear();
			std::mem::take(&mut state.by_id)
		};
		drop(watches);
	}

	#[must_use]
	pub fn get(&self, id: &tg::watch::Id) -> Option<Arc<Watch>> {
		let state = self.0.lock().unwrap();
		state.by_id.get(id).cloned()
	}

	#[must_use]
	pub fn get_by_key(&self, key: &Key) -> Option<Arc<Watch>> {
		let state = self.0.lock().unwrap();
		let id = state.by_key.get(key)?;
		state.by_id.get(id).cloned()
	}

	#[must_use]
	pub fn get_by_path(&self, principal: &tg::Principal, path: &Path) -> Vec<Arc<Watch>> {
		let state = self.0.lock().unwrap();
		let Some(ids) = state.by_path.get(&(principal.clone(), path.to_owned())) else {
			return Vec::new();
		};
		ids.iter()
			.filter_map(|id| state.by_id.get(id).cloned())
			.collect()
	}

	#[must_use]
	pub fn list(&self, principal: &tg::Principal, path: Option<&Path>) -> Vec<tg::watch::Data> {
		let state = self.0.lock().unwrap();
		if let Some(path) = path {
			let Some(ids) = state.by_path.get(&(principal.clone(), path.to_owned())) else {
				return Vec::new();
			};
			ids.iter()
				.filter_map(|id| state.by_id.get(id).map(|watch| watch.data()))
				.collect()
		} else {
			state
				.by_id
				.values()
				.filter(|watch| watch.principal() == principal)
				.map(|watch| watch.data())
				.collect()
		}
	}

	pub fn remove(&self, id: &tg::watch::Id) -> Option<Arc<Watch>> {
		let removed = {
			let mut state = self.0.lock().unwrap();
			Self::remove_inner(&mut state, id)
		};
		removed
	}

	pub fn remove_by_path(&self, principal: &tg::Principal, path: &Path) -> Vec<Arc<Watch>> {
		let removed = {
			let mut state = self.0.lock().unwrap();
			let ids = state
				.by_path
				.remove(&(principal.clone(), path.to_owned()))
				.unwrap_or_default();
			ids.into_iter()
				.filter_map(|id| {
					let watch = state.by_id.remove(&id)?;
					state.by_key.remove(watch.key());
					Some(watch)
				})
				.collect()
		};
		removed
	}

	pub fn remove_if_id(&self, key: &Key, id: &tg::watch::Id) -> Option<Arc<Watch>> {
		let removed = {
			let mut state = self.0.lock().unwrap();
			if state.by_key.get(key) != Some(id) {
				return None;
			}
			Self::remove_inner(&mut state, id)
		};
		removed
	}

	pub fn try_insert_vacant(&self, watch: Arc<Watch>) -> Result<(), Arc<Watch>> {
		let mut state = self.0.lock().unwrap();
		if state.by_key.contains_key(watch.key()) {
			return Err(watch);
		}
		let id = watch.id().clone();
		let key = watch.key().clone();
		let path_key = (key.principal.clone(), key.path.clone());
		state.by_key.insert(key, id.clone());
		state
			.by_path
			.entry(path_key)
			.or_default()
			.insert(id.clone());
		state.by_id.insert(id, watch);

		Ok(())
	}

	fn remove_inner(state: &mut State, id: &tg::watch::Id) -> Option<Arc<Watch>> {
		let watch = state.by_id.remove(id)?;
		let key = watch.key();
		state.by_key.remove(key);
		let path_key = (key.principal.clone(), key.path.clone());
		if let Some(ids) = state.by_path.get_mut(&path_key) {
			ids.remove(id);
			if ids.is_empty() {
				state.by_path.remove(&path_key);
			}
		}

		Some(watch)
	}
}
