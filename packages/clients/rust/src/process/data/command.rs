use crate::prelude::*;

#[cfg(test)]
mod tests;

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

impl tg::Referent<tg::Either<Box<tg::command::Data>, tg::command::Id>> {
	pub fn command_id(&self) -> tg::Result<tg::command::Id> {
		match &self.node {
			tg::Either::Left(command) => command.id(),
			tg::Either::Right(id) => Ok(id.clone()),
		}
	}

	#[must_use]
	pub fn objects(&self) -> Vec<tg::object::Id> {
		match &self.node {
			tg::Either::Left(command) => command.objects(),
			tg::Either::Right(id) => vec![id.clone().into()],
		}
	}

	pub async fn resolve_with_instance<I>(&self, instance: &I) -> tg::Result<tg::command::Data>
	where
		I: tg::Instance,
	{
		let command = match &self.node {
			tg::Either::Left(command) => command.as_ref().clone(),
			tg::Either::Right(id) => {
				tg::Command::with_id(id.clone())
					.data_with_instance(instance)
					.await?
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

		self
	}
}
