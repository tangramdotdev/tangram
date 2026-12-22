#[must_use]
pub fn matches(actual: &str, expected: &str) -> bool {
	let actual = blake3::hash(actual.as_bytes());
	let expected = blake3::hash(expected.as_bytes());
	aws_lc_rs::constant_time::verify_slices_are_equal(actual.as_bytes(), expected.as_bytes())
		.is_ok()
}

#[cfg(test)]
mod tests {
	use {super::*, tangram_client::prelude::*};

	#[test]
	fn token_matches_compares_in_constant_time() {
		let first = tg::token::String::generate().to_string();
		let second = tg::token::String::generate().to_string();
		assert!(matches(&first, &first));
		assert!(!matches(&first, &second));
		assert!(!matches(&first, "short"));
	}
}
