use crate::prelude::*;

#[cfg(test)]
mod tests;

pub use self::data::Data;

pub mod data;

#[derive(Clone, Debug)]
pub struct Outcome {
	pub checksum: Option<tg::Checksum>,
	pub error: Option<tg::Error>,
	pub exit: u8,
	pub output: Option<tg::Value>,
}

impl Outcome {
	pub fn into_output(self) -> tg::Result<tg::Value> {
		if let Some(error) = self.error {
			return Err(error);
		}
		match self.exit {
			0 => (),
			1..128 => {
				return Err(tg::error!("the process exited with code {}", self.exit));
			},
			128.. => {
				let signal = self.exit - 128;
				return Err(tg::error!("the process exited with signal {signal}"));
			},
		}
		let output = self.output.unwrap_or(tg::Value::Null);
		Ok(output)
	}
}

impl Outcome {
	pub(super) fn try_from_data_with_process(data: Data, id: &tg::process::Id) -> tg::Result<Self> {
		let outcome = Self::try_from_data(data)?;
		Self::set_ancestors(id, outcome.error.as_ref(), outcome.output.as_ref());
		Ok(outcome)
	}

	pub(super) fn set_ancestors(
		id: &tg::process::Id,
		error: Option<&tg::Error>,
		output: Option<&tg::Value>,
	) {
		let ancestor = tg::object::Ancestor::new(id.clone().into(), None);
		let mut objects = output.map(tg::Value::objects).unwrap_or_default();
		if let Some(error) = error {
			if let Some(object) = error.state().object() {
				objects.extend(object.children());
			} else {
				error.state().set_ancestor(Some(ancestor.clone()));
			}
		}
		for object in objects {
			object.state().set_ancestor(Some(ancestor.clone()));
		}
	}

	pub fn try_from_data(data: Data) -> tg::Result<Self> {
		let error = data
			.error
			.map(|either| match either {
				tg::Either::Left(data) => {
					let object = tg::error::Object::try_from_data(data)?;
					Ok::<_, tg::Error>(tg::Error::with_object(object))
				},
				tg::Either::Right(error) => Ok(tg::Error::with_id(error)),
			})
			.transpose()?;
		Ok(Self {
			checksum: data.checksum,
			error,
			exit: data.exit,
			output: data.output.map(TryInto::try_into).transpose()?,
		})
	}

	#[must_use]
	pub fn to_data(&self) -> Data {
		Data {
			checksum: self.checksum.clone(),
			error: self.error.as_ref().map(tg::Error::to_data_or_id),
			exit: self.exit,
			output: self.output.as_ref().map(tg::Value::to_data),
		}
	}
}

impl TryFrom<Data> for Outcome {
	type Error = tg::Error;

	fn try_from(value: Data) -> Result<Self, Self::Error> {
		Self::try_from_data(value)
	}
}
