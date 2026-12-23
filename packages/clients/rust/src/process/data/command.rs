use {crate::prelude::*, std::collections::BTreeMap};

#[cfg(test)]
mod tests;

pub trait CommandExt {
	fn command_id(&self) -> tg::Result<tg::command::Id>;
	fn objects(&self) -> Vec<tg::object::Id>;
	fn object_args(
		&self,
		ancestors: &BTreeMap<tg::object::Id, Vec<tg::object::Id>>,
	) -> Vec<tg::node::Arg<tg::object::Id>> {
		self.objects()
			.into_iter()
			.map(|id| {
				let path = ancestors.get(&id).cloned().unwrap_or_default();
				tg::node::Arg::new(id, path)
			})
			.collect()
	}
}

impl tg::command::Data {
	#[must_use]
	pub fn with_spawn_arg(arg: tg::process::spawn::CommandArg, host: String) -> Self {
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

	pub fn id(&self) -> tg::Result<tg::command::Id> {
		let bytes = self.clone().without_location().serialize()?;
		let id = tg::command::Id::new(&bytes);
		Ok(id)
	}

	#[must_use]
	pub fn objects(&self) -> Vec<tg::object::Id> {
		let mut objects = std::collections::BTreeSet::new();
		self.children(&mut objects);
		objects.into_iter().collect()
	}

	#[must_use]
	pub fn to_spawn_arg(&self) -> tg::process::spawn::CommandArg {
		tg::process::spawn::CommandArg {
			ancestors: BTreeMap::new(),
			args: self.args.clone(),
			cwd: self.cwd.clone(),
			env: self.env.clone(),
			executable: self.executable.clone(),
			host: Some(self.host.clone()),
			stdin: self.stdin.clone(),
			user: self.user.clone(),
		}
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

		self
	}
}

impl CommandExt for tg::Either<Box<tg::command::Data>, tg::command::Id> {
	fn command_id(&self) -> tg::Result<tg::command::Id> {
		match self {
			tg::Either::Left(command) => command.id(),
			tg::Either::Right(id) => Ok(id.clone()),
		}
	}

	fn objects(&self) -> Vec<tg::object::Id> {
		match self {
			tg::Either::Left(command) => command.objects(),
			tg::Either::Right(id) => vec![id.clone().into()],
		}
	}
}
