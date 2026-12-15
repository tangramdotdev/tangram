use tangram_client::prelude::*;

pub enum Update<'a> {
	Delete,
	Expire(i64),
	Put(&'a crate::checkout::put::Arg),
}

#[must_use]
pub fn expires_at(tokens: &tg::authorization::Tokens) -> Option<i64> {
	tokens
		.iter()
		.flat_map(|(_, tokens)| tokens)
		.map(|token| token.body.expires_at)
		.filter(|expires_at| *expires_at != i64::MAX)
		.min()
}

impl Update<'_> {
	pub fn apply(self, tokens: &mut tg::authorization::Tokens) {
		match self {
			Self::Delete => tokens.clear(),
			Self::Expire(now) => tokens.retain_unexpired(now),
			Self::Put(arg) => {
				tokens.inherit(&arg.tokens);
				tokens.retain_unexpired(arg.touched_at);
			},
		}
	}
}
