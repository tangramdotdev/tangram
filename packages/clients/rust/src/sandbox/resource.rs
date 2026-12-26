use {
	crate::prelude::*,
	deser::adapters::{As, FromInto, PickFirst, TryFromInto},
	tangram_util::deser::is_default,
};

// Try the bounds first so that invalid fields are reported by name.
type Input<T> = As<Bounds<T>, PickFirst<(Bounds<T>, FromInto<T>)>>;

/// A resource reservation and an optional upper bound on consumption.
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(deserialize_as = TryFromInto<Input<T>>)]
pub struct Resource<T: Default + PartialEq> {
	/// The upper bound on consumption, where none means no limit.
	#[deser(skip_serializing_if = Option::is_none)]
	#[tangram_serialize(id = 0, default, skip_serializing_if = "Option::is_none")]
	pub max: Option<T>,

	/// The amount that is reserved.
	#[deser(skip_serializing_if = is_default)]
	#[tangram_serialize(id = 1, default, skip_serializing_if = "is_default")]
	pub min: T,
}

#[derive(deser::Deserialize)]
struct Bounds<T> {
	max: Option<T>,
	min: Option<T>,
}

impl<T: Copy + Default + PartialOrd> Resource<T> {
	#[must_use]
	pub fn new(min: T, max: T) -> Self {
		Self {
			max: Some(max),
			min,
		}
	}

	#[must_use]
	pub fn with_min(min: T) -> Self {
		Self { max: None, min }
	}

	/// Get the maximum that admission accounts for, which is the minimum when there is no maximum.
	#[must_use]
	pub fn accounted_max(self) -> T {
		self.max.unwrap_or(self.min)
	}

	pub fn validate(self) -> tg::Result<()> {
		if self.min < T::default() || self.max.is_some_and(|max| max < self.min) {
			return Err(tg::error!(
				"the resource bounds must satisfy 0 <= min <= max"
			));
		}
		Ok(())
	}
}

impl<T: Copy + Default + PartialOrd> TryFrom<Input<T>> for Resource<T> {
	type Error = tg::Error;

	fn try_from(value: Input<T>) -> tg::Result<Self> {
		let value = value.into_inner();
		let resource = Self {
			max: value.max,
			min: value.min.unwrap_or_default(),
		};
		resource.validate()?;
		Ok(resource)
	}
}

impl<T: Copy + Default + PartialEq> From<T> for Resource<T> {
	fn from(max: T) -> Self {
		Self {
			max: Some(max),
			min: T::default(),
		}
	}
}

impl<T> From<T> for Bounds<T> {
	fn from(max: T) -> Self {
		Self {
			max: Some(max),
			min: None,
		}
	}
}

impl Resource<u64> {
	/// Check whether this available capacity admits a request, where an available maximum of none means no limit.
	#[must_use]
	pub fn contains(self, requested: Self, overcommit: u64) -> bool {
		let cost = Self::cost(requested, overcommit);
		overcommit > 0
			&& requested.min <= self.min
			&& self.max.is_none_or(|max| cost <= u128::from(max))
	}

	/// Subtract a request from this available capacity.
	#[must_use]
	pub fn subtract(self, requested: Self, overcommit: u64) -> Self {
		let cost = Self::cost(requested, overcommit);
		let max = self.max.map(|max| {
			let max = u128::from(max).saturating_sub(cost);
			u64::try_from(max).unwrap_or(u64::MAX)
		});
		let min = self.min.saturating_sub(requested.min);
		let min = max.map_or(min, |max| min.min(max / overcommit.max(1)));
		Self { max, min }
	}

	/// Get the cost of a request, which charges its minimum in full and the rest of its maximum once.
	fn cost(requested: Self, overcommit: u64) -> u128 {
		u128::from(requested.min) * u128::from(overcommit)
			+ u128::from(requested.accounted_max().saturating_sub(requested.min))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn scalar_and_bounds_have_consistent_defaults() {
		for (json, expected) in [
			("4", Resource::new(0, 4)),
			("{}", Resource::default()),
			(r#"{"max":4}"#, Resource::new(0, 4)),
			(r#"{"min":4}"#, Resource::with_min(4)),
			(r#"{"min":2,"max":4}"#, Resource::new(2, 4)),
		] {
			let resource: Resource<u64> = deser_json::from_str(json).unwrap();
			assert_eq!(resource, expected);
			let bytes = tangram_serialize::to_vec(&resource).unwrap();
			let decoded: Resource<u64> = tangram_serialize::from_slice(&bytes).unwrap();
			assert_eq!(decoded, resource);
		}
	}

	#[test]
	fn query_bounds_and_json_bounds_preserve_the_same_value() {
		let arg = crate::sandbox::create::Arg {
			cpu: Some(crate::sandbox::Cpu::new(
				crate::sandbox::Amount::from_millis(250),
				crate::sandbox::Amount::from_millis(1000),
			)),
			memory: Some(Resource::new(268_435_456, 1_073_741_824)),
			storage: Some(Resource::new(1_073_741_824, 10_737_418_240)),
			..Default::default()
		};
		let query = tangram_uri::query::to_string(&arg).unwrap();
		assert!(
			tangram_uri::query::from_str_strict::<crate::sandbox::create::Arg>(&format!(
				"{query}&memory[other]=1"
			))
			.is_err()
		);
		let decoded: crate::sandbox::create::Arg =
			tangram_uri::query::from_str_strict(&query).unwrap();
		assert_eq!(decoded.cpu, arg.cpu);
		assert_eq!(decoded.memory, arg.memory);
		assert_eq!(decoded.storage, arg.storage);
	}

	#[test]
	fn scalar_query_values_preserve_precision() {
		let query = "cpu=0.25&memory=18446744073709551615";
		let arg: crate::sandbox::create::Arg = tangram_uri::query::from_str_strict(query).unwrap();
		assert_eq!(arg.cpu.unwrap().max.unwrap().millis(), 250);
		assert_eq!(arg.memory, Some(Resource::from(u64::MAX)));
	}

	#[test]
	fn ignores_unknown_fields() {
		let json = r#"{"other":{"nested":true},"max":4}"#;
		let resource = deser_json::from_str::<Resource<u64>>(json).unwrap();
		assert_eq!(resource, Resource::new(0, 4));
	}

	#[test]
	fn rejects_invalid_and_duplicate_bounds() {
		for json in [r#"{"min":5,"max":4}"#, r#"{"max":null,"max":4}"#] {
			assert!(deser_json::from_str::<Resource<u64>>(json).is_err());
		}
	}
}
