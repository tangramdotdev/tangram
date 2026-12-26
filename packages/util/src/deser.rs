use deser::adapters::{DisplayFromStr, PickFirst, Same};

/// Accept the native value or its string representation and serialize the native value.
pub type ValueOrString = PickFirst<(Same, DisplayFromStr)>;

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
