use {
	deser::{
		Atom, ContainerShape, Error, ErrorKind, State,
		adapters::{DisplayFromStr, PickFirst, Same},
		de::{Deserialize, OwnedSink, Sink, SinkHandle},
		ser::{Describe, Emit, Serialize},
	},
	std::borrow::Cow,
	tangram_either::Either,
};

#[cfg(test)]
mod tests;

/// Accept the native value or its string representation and serialize the native value.
pub type ValueOrString = PickFirst<(Same, DisplayFromStr)>;

/// Read an object as the left side and a string, or the text of a query, as the right side, so that an invalid value reports the error of its own side.
pub struct ObjectOrString;

struct ObjectOrStringSink<'a, 'de, L, R> {
	out: &'a mut Option<Either<L, R>>,
	side: Option<Either<OwnedSink<'de, L>, OwnedSink<'de, R>>>,
}

#[must_use]
pub fn return_false() -> bool {
	false
}

#[must_use]
pub fn return_true() -> bool {
	true
}

#[must_use]
pub fn is_false(value: &bool) -> bool {
	!*value
}

#[must_use]
pub fn is_true(value: &bool) -> bool {
	*value
}

pub fn is_default<T: Default + PartialEq>(value: &T) -> bool {
	value == &T::default()
}

impl<'de, L, R> ObjectOrStringSink<'_, 'de, L, R>
where
	L: Deserialize<'de>,
	R: Deserialize<'de>,
{
	/// Get the sink of the side that the value's type chose.
	fn side(&mut self) -> Result<&mut (dyn Sink<'de> + '_), Error> {
		match &mut self.side {
			Some(Either::Left(sink)) => Ok(sink.get_mut()),
			Some(Either::Right(sink)) => Ok(sink.get_mut()),
			None => Err(Self::unexpected()),
		}
	}

	fn unexpected() -> Error {
		Error::new(ErrorKind::InvalidType, "expected an object or a string")
	}
}

impl<'de, L, R> Deserialize<'de, Either<L, R>> for ObjectOrString
where
	L: Deserialize<'de>,
	R: Deserialize<'de>,
{
	fn deserialize_into<'out>(
		out: &'out mut Option<Either<L, R>>,
		state: &mut State,
	) -> SinkHandle<'out, 'de> {
		let sink = ObjectOrStringSink { out, side: None };
		SinkHandle::arena(sink, state)
	}

	fn expecting() -> Cow<'static, str> {
		Cow::Borrowed("an object or a string")
	}
}

impl<L, R> Serialize<Either<L, R>> for ObjectOrString
where
	Either<L, R>: Serialize,
{
	fn serialize<'a>(value: &'a Either<L, R>, state: &mut State) -> Result<Emit<'a>, Error> {
		<Either<L, R> as Serialize>::serialize(value, state)
	}

	fn finish(value: &Either<L, R>, state: &mut State) -> Result<(), Error> {
		<Either<L, R> as Serialize>::finish(value, state)
	}

	fn is_optional(value: &Either<L, R>) -> bool {
		<Either<L, R> as Serialize>::is_optional(value)
	}

	fn describe(value: &Either<L, R>, describe: &mut dyn Describe) {
		<Either<L, R> as Serialize>::describe(value, describe);
	}

	fn container_shape(value: &Either<L, R>) -> ContainerShape {
		<Either<L, R> as Serialize>::container_shape(value)
	}
}

impl<'de, L, R> Sink<'de> for ObjectOrStringSink<'_, 'de, L, R>
where
	L: Deserialize<'de>,
	R: Deserialize<'de>,
{
	fn atom(&mut self, atom: Atom, state: &mut State) -> Result<(), Error> {
		if !matches!(atom, Atom::Lexical(_) | Atom::Str(_)) {
			return Err(Self::unexpected());
		}
		self.side = Some(Either::Right(OwnedSink::deserialize(state)));
		self.side()?.atom(atom, state)
	}

	fn borrowed_atom(&mut self, atom: Atom<'de>, state: &mut State) -> Result<(), Error> {
		if !matches!(atom, Atom::Lexical(_) | Atom::Str(_)) {
			return Err(Self::unexpected());
		}
		self.side = Some(Either::Right(OwnedSink::deserialize(state)));
		self.side()?.borrowed_atom(atom, state)
	}

	fn map(&mut self, state: &mut State) -> Result<(), Error> {
		self.side = Some(Either::Left(OwnedSink::deserialize(state)));
		self.side()?.map(state)
	}

	fn seq(&mut self, _state: &mut State) -> Result<(), Error> {
		Err(Self::unexpected())
	}

	fn next_key(&mut self, state: &mut State) -> Result<SinkHandle<'_, 'de>, Error> {
		self.side()?.next_key(state)
	}

	fn next_value(&mut self, state: &mut State) -> Result<SinkHandle<'_, 'de>, Error> {
		self.side()?.next_value(state)
	}

	fn value_for_key(
		&mut self,
		key: &str,
		state: &mut State,
	) -> Result<Option<SinkHandle<'_, 'de>>, Error> {
		self.side()?.value_for_key(key, state)
	}

	fn recover(&mut self, error: Error, state: &mut State) -> Result<(), Error> {
		match &mut self.side {
			Some(Either::Left(sink)) => sink.get_mut().recover(error, state),
			Some(Either::Right(sink)) => sink.get_mut().recover(error, state),
			None => Err(error),
		}
	}

	fn finish(&mut self, state: &mut State) -> Result<(), Error> {
		self.side()?.finish(state)?;
		*self.out = match self.side.take() {
			Some(Either::Left(mut sink)) => sink.take().map(Either::Left),
			Some(Either::Right(mut sink)) => sink.take().map(Either::Right),
			None => None,
		};
		Ok(())
	}

	fn expecting(&self) -> Cow<'_, str> {
		Cow::Borrowed("an object or a string")
	}
}
