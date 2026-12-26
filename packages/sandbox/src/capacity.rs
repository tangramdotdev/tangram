use {std::path::Path, tangram_client::prelude::*};

pub fn detect(path: &Path) -> tg::Result<(u64, u64)> {
	let contents = std::fs::read_to_string("/proc/meminfo")
		.map_err(|error| tg::error!(!error, "failed to read the host memory capacity"))?;
	let mut memory = field(&contents, "MemAvailable:")?;
	let current = std::fs::read_to_string("/proc/self/cgroup")
		.map_err(|error| tg::error!(!error, "failed to read the runner cgroup"))?;
	let current = current
		.lines()
		.find_map(|line| line.strip_prefix("0::"))
		.ok_or_else(|| tg::error!("the runner requires cgroup v2"))?;
	let current = std::path::PathBuf::from("/sys/fs/cgroup").join(current.trim_start_matches('/'));
	for ancestor in current
		.ancestors()
		.take_while(|ancestor| ancestor.starts_with("/sys/fs/cgroup"))
	{
		for (available, limit, used) in [(&mut memory, "memory.max", "memory.current")] {
			let Ok(limit) = std::fs::read_to_string(ancestor.join(limit)) else {
				continue;
			};
			if limit.trim() == "max" {
				continue;
			}
			let limit = limit
				.trim()
				.parse::<u64>()
				.map_err(|error| tg::error!(!error, "invalid ancestor resource limit"))?;
			let used = std::fs::read_to_string(ancestor.join(used)).map_err(|error| {
				tg::error!(!error, "failed to read the ancestor resource usage")
			})?;
			let used = used
				.trim()
				.parse::<u64>()
				.map_err(|error| tg::error!(!error, "invalid ancestor resource usage"))?;

			// Count the page cache as available, as `MemAvailable` does, because the kernel reclaims it before it enforces the limit.
			let statistics =
				std::fs::read_to_string(ancestor.join("memory.stat")).map_err(|error| {
					tg::error!(!error, "failed to read the ancestor memory statistics")
				})?;
			let used = used.saturating_sub(page_cache(&statistics)?);
			*available = (*available).min(limit.saturating_sub(used));
		}
	}
	let statistics = rustix::fs::statvfs(path)
		.map_err(|error| tg::error!(!error, "failed to read the host disk capacity"))?;
	let storage = statistics
		.f_bavail
		.checked_mul(statistics.f_frsize)
		.ok_or_else(|| tg::error!("the disk capacity overflowed"))?;
	Ok((memory, storage))
}

/// Get the bytes of the page cache on the file lists of `memory.stat`, which exclude shared memory.
fn page_cache(statistics: &str) -> tg::Result<u64> {
	let mut total = 0u64;
	for name in ["active_file", "inactive_file"] {
		let value = statistics
			.lines()
			.find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
			.ok_or_else(|| tg::error!(%name, "the memory statistic is missing"))?
			.trim()
			.parse::<u64>()
			.map_err(|error| tg::error!(!error, %name, "invalid memory statistic"))?;
		total = total.saturating_add(value);
	}

	Ok(total)
}

fn field(contents: &str, name: &str) -> tg::Result<u64> {
	let value = contents
		.lines()
		.find_map(|line| line.strip_prefix(name))
		.and_then(|value| value.split_ascii_whitespace().next())
		.ok_or_else(|| tg::error!("the host memory capacity is missing"))?;
	let value = value
		.parse::<u64>()
		.map_err(|error| tg::error!(!error, "invalid host memory capacity"))?;
	value
		.checked_mul(1024)
		.ok_or_else(|| tg::error!("the memory capacity overflowed"))
}

#[cfg(test)]
mod tests {
	// The page cache is the sum of the active and inactive file lists.
	#[test]
	fn page_cache() {
		let statistics = "anon 1\nfile 90\nshmem 20\ninactive_file 30\nactive_file 40\n";
		assert_eq!(super::page_cache(statistics).unwrap(), 70);
		assert!(super::page_cache("anon 1\n").is_err());
	}
}
