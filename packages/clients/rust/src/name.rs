use {crate::prelude::*, std::path::PathBuf};

#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	Hash,
	Ord,
	PartialEq,
	PartialOrd,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Name {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub custom: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::object::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "Option::is_none")]
	pub tag: Option<tg::Specifier>,
}

#[derive(serde::Deserialize)]
#[serde(remote = "Name", deny_unknown_fields)]
pub(crate) struct NameArg {
	#[serde(default)]
	custom: Option<String>,

	#[serde(default)]
	id: Option<tg::object::Id>,

	#[serde(default)]
	path: Option<PathBuf>,

	#[serde(default)]
	tag: Option<tg::Specifier>,
}

crate::request::deserialize_as!(NameArg, Name);

impl Name {
	pub fn inherit(&mut self, parent: &Self) {
		if self.id.is_some() || self.tag.is_some() {
			return;
		}
		self.id.clone_from(&parent.id);
		self.tag.clone_from(&parent.tag);
		Self::inherit_path(&mut self.path, parent.path.as_deref());
	}

	pub(crate) fn inherit_path(path: &mut Option<PathBuf>, parent: Option<&std::path::Path>) {
		let Some(parent) = parent else {
			return;
		};
		*path = Some(match path {
			None => parent.to_owned(),
			Some(relative) => {
				let path = parent.parent().unwrap_or(parent).join(relative);
				tangram_util::path::normalize(&path)
			},
		});
	}
}

impl From<String> for Name {
	fn from(custom: String) -> Self {
		Self {
			custom: Some(custom),
			..Default::default()
		}
	}
}

impl From<&str> for Name {
	fn from(custom: &str) -> Self {
		custom.to_owned().into()
	}
}

impl From<tg::referent::Options> for Name {
	fn from(options: tg::referent::Options) -> Self {
		Self {
			custom: options.name,
			id: options.id,
			path: options.path,
			tag: options.tag,
		}
	}
}
