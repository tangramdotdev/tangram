use {
	super::{Builder, Data},
	crate::prelude::*,
	futures::{TryStreamExt as _, stream::FuturesOrdered},
	std::borrow::Cow,
};

#[derive(Clone, Debug, Default)]
pub struct Template {
	pub components: Vec<Component>,
}

#[derive(
	Clone,
	Debug,
	derive_more::From,
	derive_more::IsVariant,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Component {
	String(String),
	Artifact(tg::Artifact),
	Placeholder(tg::Placeholder),
	Secret(tg::Secret),
}

impl Template {
	#[must_use]
	pub fn builder() -> Builder {
		Builder::new()
	}

	#[must_use]
	pub fn with_components(components: impl IntoIterator<Item = Component>) -> Self {
		Self::builder().components(components).build()
	}

	#[must_use]
	pub fn components(&self) -> &[Component] {
		&self.components
	}

	pub fn artifacts(&self) -> impl Iterator<Item = &tg::Artifact> {
		self.components
			.iter()
			.filter_map(|component| match component {
				Component::String(_) | Component::Placeholder(_) | Component::Secret(_) => None,
				Component::Artifact(artifact) => Some(artifact),
			})
	}

	#[must_use]
	pub fn objects(&self) -> Vec<tg::object::Handle> {
		self.artifacts()
			.map(|artifact| artifact.clone().into())
			.collect()
	}

	#[must_use]
	pub fn to_data(&self) -> Data {
		let components = self
			.components
			.iter()
			.map(tg::template::Component::to_data)
			.collect();
		Data { components }
	}

	pub fn try_from_data(data: Data) -> tg::Result<Self> {
		let components = data
			.components
			.into_iter()
			.map(TryInto::try_into)
			.collect::<tg::Result<_>>()?;
		Ok(Self { components })
	}

	pub fn try_render_sync<'a, F>(&'a self, mut f: F) -> tg::Result<String>
	where
		F: (FnMut(&'a Component) -> tg::Result<Cow<'a, str>>) + 'a,
	{
		let mut string = String::new();
		for component in &self.components {
			string.push_str(&f(component)?);
		}
		Ok(string)
	}

	pub async fn try_render<'a, F, Fut>(&'a self, f: F) -> tg::Result<String>
	where
		F: (FnMut(&'a Component) -> Fut) + 'a,
		Fut: Future<Output = tg::Result<String>> + 'a,
	{
		Ok(self
			.components
			.iter()
			.map(f)
			.collect::<FuturesOrdered<_>>()
			.try_collect::<Vec<_>>()
			.await?
			.join(""))
	}
}

impl Component {
	#[must_use]
	pub fn to_data(&self) -> tg::template::data::Component {
		match self {
			Self::String(string) => tg::template::data::Component::String(string.clone()),
			Self::Artifact(artifact) => {
				let artifact = artifact.to_referent();
				tg::template::data::Component::Artifact(artifact)
			},
			Self::Placeholder(placeholder) => {
				tg::template::data::Component::Placeholder(placeholder.to_data())
			},
			Self::Secret(secret) => tg::template::data::Component::Secret(secret.clone()),
		}
	}
}

impl From<Component> for Template {
	fn from(value: Component) -> Self {
		vec![value].into()
	}
}

impl From<Vec<Component>> for Template {
	fn from(value: Vec<Component>) -> Self {
		Self::builder().components(value).build()
	}
}

impl FromIterator<Component> for Template {
	fn from_iter<I: IntoIterator<Item = Component>>(value: I) -> Self {
		Self::builder().components(value).build()
	}
}

impl From<String> for Template {
	fn from(value: String) -> Self {
		vec![Component::String(value)].into()
	}
}

impl From<&str> for Template {
	fn from(value: &str) -> Self {
		value.to_owned().into()
	}
}

impl TryFrom<tg::template::data::Component> for Component {
	type Error = tg::Error;

	fn try_from(data: tg::template::data::Component) -> tg::Result<Self, Self::Error> {
		Ok(match data {
			tg::template::data::Component::String(string) => Self::String(string),
			tg::template::data::Component::Artifact(referent) => {
				let artifact = tg::Artifact::with_referent(referent);
				Self::Artifact(artifact)
			},
			tg::template::data::Component::Placeholder(data) => {
				Self::Placeholder(tg::Placeholder::try_from_data(data)?)
			},
			tg::template::data::Component::Secret(secret) => Self::Secret(secret),
		})
	}
}

impl std::fmt::Display for Template {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let mut printer = tg::value::print::Printer::new(f, tg::value::print::Options::default());
		printer.template(self)?;
		Ok(())
	}
}

impl From<tg::Directory> for Component {
	fn from(value: tg::Directory) -> Self {
		Self::Artifact(value.into())
	}
}

impl From<tg::File> for Component {
	fn from(value: tg::File) -> Self {
		Self::Artifact(value.into())
	}
}

impl From<tg::Symlink> for Component {
	fn from(value: tg::Symlink) -> Self {
		Self::Artifact(value.into())
	}
}
