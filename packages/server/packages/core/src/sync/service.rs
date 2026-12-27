use tangram_client::prelude::*;

/// A request to a sync's service to verify a node's permissions and storage.
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct VerifyArg {
	#[tangram_serialize(id = 0)]
	pub node: tg::Id,

	#[tangram_serialize(id = 1)]
	pub permissions: tg::authorization::permission::Set,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Option::is_none")]
	pub principal: Option<tg::Principal>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub root: Option<tg::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub root_permissions: Option<tg::authorization::permission::Set>,

	#[tangram_serialize(id = 2)]
	pub storage: tg::storage::Set,
}

/// A sync service's response, which is an error, a verified node, or neither when the sync finished without the node.
#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Response {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub error: Option<tg::error::Data>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub output: Option<Output>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(content = "value", rename_all = "snake_case", tag = "kind")]
pub enum Output {
	#[tangram_serialize(id = 0)]
	Object(ObjectOutput),

	#[tangram_serialize(id = 1)]
	Process(ProcessOutput),
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ObjectOutput {
	#[tangram_serialize(id = 2)]
	pub entries: Vec<(tg::Id, tangram_cache::permission::Entry)>,

	#[tangram_serialize(id = 1)]
	pub permissions: tg::authorization::permission::object::Set,

	#[tangram_serialize(id = 0)]
	pub storage: tg::object::storage::Set,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct ProcessOutput {
	#[tangram_serialize(id = 2)]
	pub entries: Vec<(tg::Id, tangram_cache::permission::Entry)>,

	#[tangram_serialize(id = 1)]
	pub permissions: tg::authorization::permission::process::Set,

	#[tangram_serialize(id = 0)]
	pub storage: tg::process::storage::Set,
}

impl VerifyArg {
	#[must_use]
	pub fn object(
		node: tg::object::Id,
		permissions: tg::authorization::permission::object::Set,
		storage: tg::object::storage::Set,
	) -> Self {
		Self {
			node: node.into(),
			permissions: tg::authorization::permission::Set::Object(permissions),
			principal: None,
			root: None,
			root_permissions: None,
			storage: tg::storage::Set::Object(storage),
		}
	}

	#[must_use]
	pub fn process(
		node: tg::process::Id,
		permissions: tg::authorization::permission::process::Set,
		storage: tg::process::storage::Set,
	) -> Self {
		Self {
			node: node.into(),
			permissions: tg::authorization::permission::Set::Process(permissions),
			principal: None,
			root: None,
			root_permissions: None,
			storage: tg::storage::Set::Process(storage),
		}
	}

	pub fn validate(&self) -> tg::Result<()> {
		let valid = match (&self.permissions, &self.storage) {
			(tg::authorization::permission::Set::Object(_), tg::storage::Set::Object(_)) => {
				self.node.kind().is_object()
			},
			(tg::authorization::permission::Set::Process(_), tg::storage::Set::Process(_)) => {
				self.node.kind() == tg::id::Kind::Process
			},
			_ => false,
		};
		if !valid {
			return Err(tg::error!(
				"the sync request permissions or storage do not match the node"
			));
		}
		if let Some(root) = &self.root {
			let root_valid = root.kind().is_object() || root.kind() == tg::id::Kind::Process;
			if !root_valid {
				return Err(tg::error!(
					"the sync request root must be an object or process"
				));
			}
			if let Some(root_permissions) = self.root_permissions {
				let matches = match root_permissions {
					tg::authorization::permission::Set::Object(_) => root.kind().is_object(),
					tg::authorization::permission::Set::Process(_) => {
						root.kind() == tg::id::Kind::Process
					},
					_ => false,
				};
				if !matches {
					return Err(tg::error!(
						"the sync request root permissions do not match the root"
					));
				}
			}
		}
		Ok(())
	}
}

impl Output {
	#[must_use]
	pub fn satisfies(&self, arg: &VerifyArg) -> bool {
		if !self.permissions().contains(arg.permissions) {
			return false;
		}
		match (self, arg.storage) {
			(Self::Object(output), tg::storage::Set::Object(required)) => {
				output.storage.contains(required)
			},
			(Self::Process(output), tg::storage::Set::Process(required)) => {
				output.storage.contains(required)
			},
			_ => false,
		}
	}

	#[must_use]
	pub fn entries(&self) -> &[(tg::Id, tangram_cache::permission::Entry)] {
		match self {
			Self::Object(output) => &output.entries,
			Self::Process(output) => &output.entries,
		}
	}

	#[must_use]
	pub fn permissions(&self) -> tg::authorization::permission::Set {
		match self {
			Self::Object(output) => tg::authorization::permission::Set::Object(output.permissions),
			Self::Process(output) => {
				tg::authorization::permission::Set::Process(output.permissions)
			},
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn permission_entries_round_trip_with_their_resources() {
		let id = tg::Id::new_uuidv7(tg::id::Kind::File);
		let entry = tangram_cache::permission::Entry {
			condition: None,
			expires_at: 42,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			)],
		};
		let output = ObjectOutput {
			entries: vec![(id, entry)],
			permissions: tg::authorization::permission::object::Set::NODE,
			storage: tg::object::storage::Set::NODE,
		};
		let output = Output::Object(output);
		let json = tangram_util::json::to_vec(&output).unwrap();
		let bytes = tangram_serialize::to_vec(&output).unwrap();
		let from_json: Output = deser_json::from_slice(&json).unwrap();
		let from_bytes: Output = tangram_serialize::from_slice(&bytes).unwrap();
		assert_eq!(from_json.entries(), output.entries());
		assert_eq!(from_bytes.entries(), output.entries());
	}
}
