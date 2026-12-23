use tangram_client::prelude::*;

#[must_use]
pub fn create() -> (tg::token::Id, String) {
	let id = tg::token::Id::new();
	let token = tg::authentication::Token::generate().to_string();
	(id, token)
}

#[must_use]
pub fn hash(token: &str) -> String {
	let mut writer = tg::checksum::Writer::new(tg::checksum::Algorithm::Blake3);
	writer.update(token.as_bytes());
	writer.finalize().to_string()
}

#[must_use]
pub fn matches(actual: &str, expected: &str) -> bool {
	let actual = blake3::hash(actual.as_bytes());
	let expected = blake3::hash(expected.as_bytes());
	aws_lc_rs::constant_time::verify_slices_are_equal(actual.as_bytes(), expected.as_bytes())
		.is_ok()
}

#[cfg(test)]
mod tests {
	use super::*;
	#[test]
	fn token_hash_uses_checksum_format() {
		let (_, token) = create();
		let hashed = hash(&token);
		let expected = format!("blake3:{}", blake3::hash(token.as_bytes()).to_hex());
		assert_eq!(hashed, expected);
		let parsed: tg::Checksum = hashed.parse().unwrap();
		assert_eq!(parsed.algorithm(), tg::checksum::Algorithm::Blake3);
		assert_eq!(parsed.to_string(), hashed);
	}

	#[test]
	fn token_matches_compares_in_constant_time() {
		let (_, first) = create();
		let (_, second) = create();
		assert!(matches(&first, &first));
		assert!(!matches(&first, &second));
		assert!(!matches(&first, "short"));
	}
}
