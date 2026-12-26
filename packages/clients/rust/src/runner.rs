mod id;

pub use self::{data::Data, id::Id};

pub mod control;
pub mod create;
pub mod data;
pub mod delete;
pub mod get;
pub mod list;

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(default)]
pub struct Capacity {
	#[tangram_serialize(id = 0)]
	pub cpu: crate::sandbox::Cpu,

	#[tangram_serialize(id = 1)]
	pub memory: crate::sandbox::Resource<u64>,
	#[tangram_serialize(id = 4)]
	pub sandboxes: u64,
	#[tangram_serialize(id = 2)]
	pub storage: crate::sandbox::Resource<u64>,
}

#[serde_with::serde_as]
#[derive(serde::Deserialize)]
#[serde(
	remote = "Capacity",
	deny_unknown_fields,
	default = "Capacity::default"
)]
pub(crate) struct CapacityArg {
	#[serde_as(deserialize_as = "crate::sandbox::ResourceArg")]
	cpu: crate::sandbox::Cpu,

	#[serde_as(deserialize_as = "crate::sandbox::ResourceArg")]
	memory: crate::sandbox::Resource<u64>,

	sandboxes: u64,

	#[serde_as(deserialize_as = "crate::sandbox::ResourceArg")]
	storage: crate::sandbox::Resource<u64>,
}

crate::request::deserialize_as!(CapacityArg, Capacity);

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	PartialEq,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[serde(default)]
pub struct Overcommit {
	#[tangram_serialize(id = 0)]
	pub cpu: u64,

	#[tangram_serialize(id = 1)]
	pub memory: u64,

	#[tangram_serialize(id = 2)]
	pub storage: u64,
}

#[derive(serde::Deserialize)]
#[serde(
	remote = "Overcommit",
	deny_unknown_fields,
	default = "Overcommit::default"
)]
pub struct OvercommitArg {
	cpu: u64,
	memory: u64,
	storage: u64,
}

crate::request::deserialize_as!(OvercommitArg, Overcommit);

impl Capacity {
	#[must_use]
	pub fn contains(self, requested: Self, overcommit: Overcommit) -> bool {
		let cpu = cpu_millis(self.cpu);
		let requested_cpu = cpu_millis(requested.cpu);
		cpu.contains(requested_cpu, overcommit.cpu)
			&& self.memory.contains(requested.memory, overcommit.memory)
			&& requested.sandboxes <= self.sandboxes
			&& self.storage.contains(requested.storage, overcommit.storage)
	}

	/// Allocate the largest bounds that fit and return the capacity to charge after borrowing from a waiting parent.
	#[must_use]
	pub fn try_allocate(
		self,
		mut requested: Self,
		lender: Option<Self>,
		overcommit: Overcommit,
		cpu_limit: u64,
	) -> Option<(Self, Self)> {
		// Limit the CPU width before splitting the request between the parent and the runner.
		let limit = crate::sandbox::Amount::from_millis(cpu_limit.saturating_mul(1000));
		if requested.cpu.min > limit {
			return None;
		}
		requested.cpu.max = requested.cpu.max.map(|max| max.min(limit));
		let (mut allocation, mut charge) = match lender {
			Some(lender) => lender.try_borrow(requested)?,
			None => (requested, requested),
		};
		allocation.cpu.max = allocation.cpu.max.map(|max| max.min(limit));
		if charge.sandboxes > self.sandboxes {
			return None;
		}

		// Reduce only the excess that the runner cannot supply.
		let (cpu, charged_cpu) = try_allocate_resource(
			cpu_millis(self.cpu),
			cpu_millis(allocation.cpu),
			cpu_millis(charge.cpu),
			overcommit.cpu,
		)?;
		allocation.cpu = cpu_amounts(cpu);
		charge.cpu = cpu_amounts(charged_cpu);
		(allocation.memory, charge.memory) = try_allocate_resource(
			self.memory,
			allocation.memory,
			charge.memory,
			overcommit.memory,
		)?;
		(allocation.storage, charge.storage) = try_allocate_resource(
			self.storage,
			allocation.storage,
			charge.storage,
			overcommit.storage,
		)?;

		Some((allocation, charge))
	}

	/// Borrow the requested capacity from a waiting lender's capacity, returning the borrowed capacity and the capacity that the borrower must also acquire from the runner. The lender lends all of its CPU, including its minimum, because a waiting lender does not use it. The lender keeps its memory and storage minima, because a waiting lender still holds its data, and lends only the range above them. The borrower acquires from the runner whatever it requests beyond what the lender lends, and a requested resource without a maximum takes whatever the lender lends.
	#[must_use]
	pub fn try_borrow(self, requested: Self) -> Option<(Self, Self)> {
		// Borrow the sandbox.
		if requested.sandboxes > self.sandboxes {
			return None;
		}

		// Borrow the CPU, including the lender's minimum.
		let (cpu, acquired_cpu) = borrow(cpu_millis(requested.cpu), cpu_millis(self.cpu));

		// Borrow the memory and storage above the lender's minima.
		let lent = |resource: crate::sandbox::Resource<u64>| crate::sandbox::Resource {
			max: resource.max.map(|max| max.saturating_sub(resource.min)),
			min: 0,
		};
		let (memory, acquired_memory) = borrow(requested.memory, lent(self.memory));
		let (storage, acquired_storage) = borrow(requested.storage, lent(self.storage));

		// Create the borrowed and acquired capacities.
		let borrowed = Self {
			cpu: cpu_amounts(cpu),
			memory,
			sandboxes: requested.sandboxes,
			storage,
		};
		let acquired = Self {
			cpu: cpu_amounts(acquired_cpu),
			memory: acquired_memory,
			sandboxes: 0,
			storage: acquired_storage,
		};

		Some((borrowed, acquired))
	}

	#[must_use]
	pub fn subtract(self, requested: Self, overcommit: Overcommit) -> Self {
		let cpu = cpu_millis(self.cpu);
		let requested_cpu = cpu_millis(requested.cpu);
		let remaining = cpu.subtract(requested_cpu, overcommit.cpu);
		let max = remaining.max.map(crate::sandbox::Amount::from_millis);
		let min = crate::sandbox::Amount::from_millis(remaining.min);
		let cpu = crate::sandbox::Cpu { max, min };
		let memory = self.memory.subtract(requested.memory, overcommit.memory);
		let sandboxes = self.sandboxes.saturating_sub(requested.sandboxes);
		let storage = self.storage.subtract(requested.storage, overcommit.storage);
		Self {
			cpu,
			memory,
			sandboxes,
			storage,
		}
	}
}

impl Default for Overcommit {
	fn default() -> Self {
		Self {
			cpu: 4,
			memory: 1,
			storage: 1,
		}
	}
}

/// Split the request between the capacity the lender already paid for and the capacity the runner must supply.
fn borrow(
	requested: crate::sandbox::Resource<u64>,
	lent: crate::sandbox::Resource<u64>,
) -> (crate::sandbox::Resource<u64>, crate::sandbox::Resource<u64>) {
	// Borrow as much of the requested minimum as is lent, and the range of the lent maximum above it.
	let minimum = requested.min.min(lent.min);
	let range = lent.accounted_max().saturating_sub(minimum);

	// Acquire the rest of the requested minimum, and the requested range beyond the lent range.
	let acquired_min = requested.min - minimum;
	let acquired_range = requested
		.accounted_max()
		.saturating_sub(requested.min)
		.saturating_sub(range);
	let acquired = crate::sandbox::Resource {
		max: (acquired_range > 0).then(|| acquired_min.saturating_add(acquired_range)),
		min: acquired_min,
	};

	// Inherit a bounded lender's limit only when it gives the borrower a positive maximum.
	let max = requested.max.or_else(|| {
		let max = requested.min.saturating_add(range);
		(lent.max.is_some() && max > 0).then_some(max)
	});
	let borrowed = crate::sandbox::Resource {
		max,
		min: requested.min,
	};

	(borrowed, acquired)
}

/// Pay for the minimum at the overcommit factor and allocate the remaining range at unit cost.
fn try_allocate_resource(
	available: crate::sandbox::Resource<u64>,
	mut allocation: crate::sandbox::Resource<u64>,
	mut charge: crate::sandbox::Resource<u64>,
	factor: u64,
) -> Option<(crate::sandbox::Resource<u64>, crate::sandbox::Resource<u64>)> {
	if factor == 0 || charge.min > available.min {
		return None;
	}
	if let Some(budget) = available.max {
		let remaining = budget.checked_sub(charge.min.checked_mul(factor)?)?;
		if let Some(max) = charge.max {
			let excess = max.checked_sub(charge.min)?;
			let reduction = excess.saturating_sub(remaining);
			charge.max = Some(max - reduction);
			allocation.max = Some(allocation.max?.checked_sub(reduction)?);
		}
	}
	if allocation.max == Some(0) {
		return None;
	}

	Some((allocation, charge))
}

fn cpu_amounts(cpu: crate::sandbox::Resource<u64>) -> crate::sandbox::Cpu {
	crate::sandbox::Cpu {
		max: cpu.max.map(crate::sandbox::Amount::from_millis),
		min: crate::sandbox::Amount::from_millis(cpu.min),
	}
}

fn cpu_millis(cpu: crate::sandbox::Cpu) -> crate::sandbox::Resource<u64> {
	crate::sandbox::Resource {
		max: cpu.max.map(crate::sandbox::Amount::millis),
		min: cpu.min.millis(),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn overcommit_consumes_only_capacity_left_after_minima() {
		let capacity = Capacity {
			cpu: crate::sandbox::Cpu::new(
				crate::sandbox::Amount::from_millis(2000),
				crate::sandbox::Amount::from_millis(8000),
			),
			memory: crate::sandbox::Resource::new(100, 200),
			sandboxes: 2,
			storage: crate::sandbox::Resource::new(100, 200),
		};
		let requested = Capacity {
			cpu: crate::sandbox::Cpu::new(
				crate::sandbox::Amount::from_millis(250),
				crate::sandbox::Amount::from_millis(1000),
			),
			memory: crate::sandbox::Resource::new(80, 100),
			sandboxes: 1,
			storage: crate::sandbox::Resource::new(80, 100),
		};
		let overcommit = Overcommit {
			cpu: 4,
			memory: 2,
			storage: 2,
		};
		assert!(capacity.contains(requested, overcommit));
		let available = capacity.subtract(requested, overcommit);
		assert_eq!(available.cpu.max.unwrap().millis(), 6250);
		assert_eq!(available.sandboxes, 1);
		assert_eq!(available.cpu.min.millis(), 1562);
		for resource in [available.memory, available.storage] {
			assert_eq!(resource, crate::sandbox::Resource::new(10, 20));
			assert!(resource.contains(20.into(), 2));
			assert!(!resource.contains(crate::sandbox::Resource::new(11, 11), 2));
		}
	}

	#[test]
	fn a_request_without_a_maximum_consumes_only_its_minimum() {
		let capacity = crate::sandbox::Resource::new(100, 400);
		let requested = crate::sandbox::Resource::with_min(50);
		assert!(capacity.contains(requested, 4));
		assert_eq!(
			capacity.subtract(requested, 4),
			crate::sandbox::Resource::new(50, 200)
		);
		assert!(capacity.contains(crate::sandbox::Resource::default(), 4));
		assert_eq!(
			capacity.subtract(crate::sandbox::Resource::default(), 4),
			capacity
		);
	}

	#[test]
	fn sandboxes_bound_admission_and_borrowing() {
		let capacity = Capacity {
			sandboxes: 1,
			..Default::default()
		};
		let requested = Capacity {
			sandboxes: 1,
			..Default::default()
		};
		let overcommit = Overcommit::default();
		assert!(capacity.contains(requested, overcommit));
		let available = capacity.subtract(requested, overcommit);
		assert!(!available.contains(requested, overcommit));
		assert!(capacity.try_borrow(requested).is_some());
		assert!(available.try_borrow(requested).is_none());
	}

	#[test]
	fn a_borrower_without_a_maximum_takes_the_lender_maximum() {
		let lender = Capacity {
			cpu: crate::sandbox::Amount::from_millis(1000).into(),
			memory: crate::sandbox::Resource::new(0, 100),
			sandboxes: 2,
			..Default::default()
		};
		let requested = Capacity {
			sandboxes: 1,
			..Default::default()
		};
		let (borrowed, acquired) = lender.try_borrow(requested).unwrap();
		assert_eq!(
			borrowed.cpu.max,
			Some(crate::sandbox::Amount::from_millis(1000))
		);
		assert_eq!(borrowed.memory.max, Some(100));
		assert_eq!(borrowed.storage.max, None);
		assert_eq!(borrowed.sandboxes, 1);
		assert_eq!(acquired, Capacity::default());
	}

	#[test]
	fn a_fixed_memory_and_storage_allocation_lends_its_slot_without_imposing_zero_limits() {
		let lender = Capacity {
			memory: crate::sandbox::Resource::new(100, 100),
			sandboxes: 1,
			storage: crate::sandbox::Resource::new(200, 200),
			..Default::default()
		};
		let requested = Capacity {
			sandboxes: 1,
			..Default::default()
		};
		let available = Capacity::default();
		let (allocation, charge) = available
			.try_allocate(requested, Some(lender), Overcommit::default(), 1)
			.unwrap();
		assert_eq!(allocation, requested);
		assert_eq!(charge, Capacity::default());
	}

	#[test]
	fn an_unbounded_lender_can_only_lend_its_cpu_minimum_and_slot() {
		let lender = Capacity {
			cpu: crate::sandbox::Cpu::with_min(crate::sandbox::Amount::from_millis(1000)),
			memory: crate::sandbox::Resource::with_min(100),
			sandboxes: 1,
			storage: crate::sandbox::Resource::with_min(200),
		};
		let requested = Capacity {
			cpu: 4.into(),
			memory: 100.into(),
			sandboxes: 1,
			storage: 200.into(),
		};
		let available = Capacity {
			cpu: 2.into(),
			memory: 40.into(),
			storage: 70.into(),
			..Default::default()
		};
		let (allocation, charge) = available
			.try_allocate(requested, Some(lender), Overcommit::default(), 4)
			.unwrap();
		assert_eq!(allocation.cpu, 3.into());
		assert_eq!(allocation.memory, 40.into());
		assert_eq!(allocation.storage, 70.into());
		assert_eq!(charge, available);

		// The next borrower cannot take the same excess from an exhausted runner.
		let remaining = available.subtract(charge, Overcommit::default());
		assert!(
			remaining
				.try_allocate(requested, Some(lender), Overcommit::default(), 4)
				.is_none()
		);
	}

	#[test]
	fn a_borrower_borrows_what_the_lender_lends_and_acquires_the_rest() {
		let lender = Capacity {
			cpu: crate::sandbox::Cpu::new(
				crate::sandbox::Amount::from_millis(2000),
				crate::sandbox::Amount::from_millis(4000),
			),
			memory: crate::sandbox::Resource::new(60, 100),
			sandboxes: 1,
			..Default::default()
		};

		// A borrower takes up to the lender's CPU minimum and acquires its own memory minimum.
		let requested = Capacity {
			cpu: crate::sandbox::Cpu::with_min(crate::sandbox::Amount::from_millis(1000)),
			memory: crate::sandbox::Resource::with_min(50),
			sandboxes: 1,
			..Default::default()
		};
		let (borrowed, acquired) = lender.try_borrow(requested).unwrap();
		assert_eq!(
			borrowed.cpu,
			crate::sandbox::Cpu::new(
				crate::sandbox::Amount::from_millis(1000),
				crate::sandbox::Amount::from_millis(4000),
			)
		);
		assert_eq!(borrowed.memory, crate::sandbox::Resource::new(50, 90));
		assert_eq!(acquired.memory, crate::sandbox::Resource::with_min(50));
		assert_eq!(acquired.cpu, crate::sandbox::Cpu::default());

		// A borrower acquires the CPU minimum beyond the lender's from the runner.
		let requested = Capacity {
			cpu: crate::sandbox::Cpu::with_min(crate::sandbox::Amount::from_millis(3000)),
			sandboxes: 1,
			..Default::default()
		};
		let (borrowed, acquired) = lender.try_borrow(requested).unwrap();
		assert_eq!(borrowed.cpu.min.millis(), 3000);
		assert_eq!(
			acquired.cpu,
			crate::sandbox::Cpu::with_min(crate::sandbox::Amount::from_millis(1000))
		);

		// A borrower acquires the range beyond what the lender lends from the runner.
		let requested = Capacity {
			cpu: crate::sandbox::Cpu::from(crate::sandbox::Amount::from_millis(6000)),
			memory: crate::sandbox::Resource::new(0, 50),
			sandboxes: 1,
			..Default::default()
		};
		let (borrowed, acquired) = lender.try_borrow(requested).unwrap();
		assert_eq!(borrowed.memory, crate::sandbox::Resource::new(0, 50));
		assert_eq!(acquired.memory, crate::sandbox::Resource::new(0, 10));
		assert_eq!(
			acquired.cpu,
			crate::sandbox::Cpu::new(
				crate::sandbox::Amount::from_millis(0),
				crate::sandbox::Amount::from_millis(2000),
			)
		);

		// A borrower cannot borrow more sandboxes than the lender has.
		let requested = Capacity {
			sandboxes: 2,
			..Default::default()
		};
		assert!(lender.try_borrow(requested).is_none());
	}
}
