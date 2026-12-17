use {
	crate::prelude::*,
	std::{collections::BTreeMap, path::PathBuf},
};

#[cfg(test)]
mod tests;

#[derive(
	Clone,
	Debug,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(deny_unknown_fields)]
pub struct Command {
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Vec::is_empty")]
	pub args: Vec<tg::command::data::Value>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub cwd: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "BTreeMap::is_empty")]
	pub env: BTreeMap<String, tg::command::data::Value>,

	#[tangram_serialize(id = 3)]
	pub executable: tg::Referent<tg::command::data::Executable>,

	#[tangram_serialize(id = 4)]
	pub host: String,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub stdin: Option<tg::Referent<tg::blob::Id>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Option::is_none")]
	pub user: Option<String>,
}

impl Command {
	#[must_use]
	pub fn new(arg: tg::process::spawn::CommandArg, host: String) -> Self {
		Self {
			args: arg.args,
			cwd: arg.cwd,
			env: arg.env,
			executable: arg.executable,
			host,
			stdin: arg.stdin,
			user: arg.user,
		}
	}

	#[must_use]
	pub fn with_command_data(data: tg::command::Data) -> Self {
		Self {
			args: data.args,
			cwd: data.cwd,
			env: data.env,
			executable: tg::Referent::with_node(data.executable),
			host: data.host,
			stdin: data.stdin.map(tg::Referent::with_node),
			user: data.user,
		}
	}

	pub fn id(&self) -> tg::Result<tg::command::Id> {
		let bytes = self.to_command_data().serialize()?;
		let id = tg::command::Id::new(&bytes);
		Ok(id)
	}

	#[must_use]
	pub fn to_command_data(&self) -> tg::command::Data {
		let data = tg::command::Data {
			args: self.args.clone(),
			cwd: self.cwd.clone(),
			env: self.env.clone(),
			executable: self.executable.node.clone(),
			host: self.host.clone(),
			stdin: self.stdin.as_ref().map(|stdin| stdin.node.clone()),
			user: self.user.clone(),
		};
		data.without_location()
	}

	#[must_use]
	pub fn objects(&self) -> Vec<tg::Referent<tg::object::Id>> {
		let mut objects = Vec::new();
		if let Some(artifact) = &self.executable.node.artifact {
			objects.push(tg::Referent::new(
				artifact.clone().into(),
				self.executable.options.clone(),
			));
		}
		for value in self.args.iter().chain(self.env.values()) {
			let (tg::command::data::Value::String(value) | tg::command::data::Value::Value(value)) =
				value;
			value.child_referents(&mut objects);
		}
		if let Some(stdin) = &self.stdin {
			objects.push(stdin.clone().map(Into::into));
		}
		objects
	}

	/// Collect the secrets whose values are rendered into the command's string args and env.
	#[must_use]
	pub fn rendered_secrets(&self) -> Vec<tg::Secret> {
		let mut secrets = Vec::new();
		for value in self.args.iter().chain(self.env.values()) {
			value.rendered_secrets(&mut secrets);
		}
		secrets
	}

	#[must_use]
	pub fn to_spawn_arg(&self) -> tg::process::spawn::CommandArg {
		tg::process::spawn::CommandArg {
			args: self.args.clone(),
			cwd: self.cwd.clone(),
			env: self.env.clone(),
			executable: self.executable.clone(),
			host: Some(self.host.clone()),
			stdin: self.stdin.clone(),
			user: self.user.clone(),
		}
	}

	#[must_use]
	pub fn without_location(mut self) -> Self {
		self.args = self
			.args
			.into_iter()
			.map(tg::command::data::Value::without_location)
			.collect();
		self.env = self
			.env
			.into_iter()
			.map(|(key, value)| (key, value.without_location()))
			.collect();
		self.executable.options.clear_location();
		if let Some(stdin) = &mut self.stdin {
			stdin.options.clear_location();
		}
		self
	}
}

impl tg::Referent<tg::Either<Box<Command>, tg::command::Id>> {
	pub fn command_id(&self) -> tg::Result<tg::command::Id> {
		match &self.node {
			tg::Either::Left(command) => command.id(),
			tg::Either::Right(id) => Ok(id.clone()),
		}
	}

	#[must_use]
	pub fn objects(&self) -> Vec<tg::Referent<tg::object::Id>> {
		match &self.node {
			tg::Either::Left(command) => command.objects(),
			tg::Either::Right(id) => {
				vec![tg::Referent::new(id.clone().into(), self.options.clone())]
			},
		}
	}

	pub async fn resolve_with_instance<I>(&self, instance: &I) -> tg::Result<Command>
	where
		I: tg::Instance,
	{
		let command = match &self.node {
			tg::Either::Left(command) => command.as_ref().clone(),
			tg::Either::Right(id) => {
				let referent = tg::Referent::new(id.clone(), self.options.clone());
				let command = tg::Command::with_referent(referent);
				let data = command.data_with_instance(instance).await?;
				Command::with_command_data(data)
			},
		};

		Ok(command)
	}
}

impl tg::process::spawn::CommandArg {
	#[must_use]
	pub fn without_location(mut self) -> Self {
		self.args = self
			.args
			.into_iter()
			.map(tg::command::data::Value::without_location)
			.collect();
		self.env = self
			.env
			.into_iter()
			.map(|(key, value)| (key, value.without_location()))
			.collect();
		self.executable.options.clear_location();
		if let Some(stdin) = &mut self.stdin {
			stdin.options.clear_location();
		}
		self
	}
}
