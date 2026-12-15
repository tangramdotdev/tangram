use tangram_client::prelude::*;

#[derive(Clone, Debug)]
pub enum Key {
	Checkout(tg::Id),
	CheckoutDependency {
		checkout: tg::Id,
		dependency: tg::Id,
	},
	CheckoutTokens(tg::Id),
	CheckoutTokensExpiresAt {
		expires_at: i64,
		id: tg::Id,
	},
	DependencyCheckout {
		checkout: tg::Id,
		dependency: tg::Id,
	},
}
