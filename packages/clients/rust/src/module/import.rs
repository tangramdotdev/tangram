use {crate::prelude::*, std::collections::BTreeMap};

#[derive(Clone, Debug, Eq, Hash, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct Import {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub kind: Option<tg::module::Kind>,

	pub reference: tg::Reference,
}

#[derive(serde::Deserialize)]
#[serde(remote = "Import", deny_unknown_fields)]
pub(crate) struct ImportArg {
	#[serde(default)]
	kind: Option<tg::module::Kind>,

	reference: tg::Reference,
}

crate::request::deserialize_as!(ImportArg, Import);

impl Import {
	pub fn with_specifier_and_attributes(
		specifier: &str,
		mut attributes: Option<BTreeMap<String, String>>,
	) -> tg::Result<Self> {
		// Parse the specifier as a reference.
		let reference = specifier.parse::<tg::Reference>()?;

		let kind = attributes
			.as_mut()
			.and_then(|attributes| attributes.remove("type").or(attributes.remove("kind")))
			.map(|kind| {
				kind.parse::<tg::module::Kind>()
					.map_err(|error| tg::error!(!error, "invalid module kind"))
			})
			.transpose()?;
		let get = attributes
			.as_mut()
			.and_then(|attributes| attributes.remove("get"))
			.map(Into::into);
		let id = attributes
			.as_mut()
			.and_then(|attributes| attributes.remove("id"))
			.map(|id| id.parse())
			.transpose()?;
		let location = attributes
			.as_mut()
			.and_then(|attributes| attributes.remove("location"))
			.map(|location| {
				location
					.parse::<tg::location::Arg>()
					.map_err(|error| tg::error!(!error, "invalid location attribute"))
			})
			.transpose()?;
		let name = attributes
			.as_mut()
			.and_then(|attributes| attributes.remove("name"));
		let path = attributes
			.as_mut()
			.and_then(|attributes| attributes.remove("path"))
			.map(Into::into);
		let source = attributes
			.as_mut()
			.and_then(|attributes| attributes.remove("source"))
			.map(Into::into);
		let store = attributes
			.as_mut()
			.and_then(|attributes| attributes.remove("store"))
			.map(|store| store.parse())
			.transpose()?;
		let tag = attributes
			.as_mut()
			.and_then(|attributes| attributes.remove("tag"))
			.map(|tag| tag.parse())
			.transpose()?;

		let options = tg::reference::Options {
			ancestors: reference.options().ancestors.clone(),
			follow: reference.options().follow,
			get: get.or(reference.options().get.clone()),
			id: id.or(reference.options().id.clone()),
			location: location.or(reference.options().location.clone()),
			name: name.or(reference.options().name.clone()),
			path: path.or(reference.options().path.clone()),
			source: source.or(reference.options().source.clone()),
			store: store.or(reference.options().store.clone()),
			tag: tag.or(reference.options().tag.clone()),
		};
		let reference = tg::Reference::with_node_and_options(reference.node().clone(), options);

		let import = Import { kind, reference };

		Ok(import)
	}
}
