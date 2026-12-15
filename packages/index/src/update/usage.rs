use {
	crate::usage::Account,
	foundationdb_tuple as fdbt,
	tangram_client::prelude::*,
	tg::authorization::permission::{Set, object, process},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UsageKind {
	Clean(Account),

	CleanAll,

	/// Preserve the exact key bytes to find and delete pending updates written before bitmask keys.
	LegacyPut {
		account: Account,
		bytes: Vec<u8>,
		permissions: Set,
		touched_at: i64,
	},

	Propagate {
		account: Account,
		touched_at: i64,
	},

	Put {
		account: Account,
		permissions: Set,
		touched_at: i64,
	},
}

impl fdbt::TuplePack for UsageKind {
	fn pack<W: std::io::Write>(
		&self,
		w: &mut W,
		depth: fdbt::TupleDepth,
	) -> std::io::Result<fdbt::VersionstampOffset> {
		let (kind, account) = match self {
			Self::Clean(account) => (1i32, account),
			Self::CleanAll => return 2i32.pack(w, depth),
			Self::LegacyPut { account, .. } | Self::Put { account, .. } => (0, account),
			Self::Propagate { account, .. } => (3, account),
		};
		let mut offset = kind.pack(w, depth)?;
		offset += account.id().to_bytes().as_ref().pack(w, depth)?;
		match self {
			Self::Clean(_) | Self::CleanAll => (),
			Self::LegacyPut {
				bytes, touched_at, ..
			} => {
				offset += bytes.as_slice().pack(w, depth)?;
				offset += touched_at.pack(w, depth)?;
			},
			Self::Propagate { touched_at, .. } => offset += touched_at.pack(w, depth)?,
			Self::Put {
				permissions,
				touched_at,
				..
			} => {
				// Use the object and process permission set tags and their raw bits.
				let (kind, bits) = match permissions {
					Set::Object(set) => (1i32, u16::from(set.bits())),
					Set::Process(set) => (3, set.bits()),
					_ => {
						return Err(std::io::Error::new(
							std::io::ErrorKind::InvalidInput,
							"invalid storage permissions",
						));
					},
				};
				offset += kind.pack(w, depth)?;
				offset += bits.pack(w, depth)?;
				offset += touched_at.pack(w, depth)?;
			},
		}

		Ok(offset)
	}
}

impl fdbt::TupleUnpack<'_> for UsageKind {
	fn unpack(input: &[u8], depth: fdbt::TupleDepth) -> fdbt::PackResult<(&[u8], Self)> {
		let (input, kind) = i32::unpack(input, depth)?;
		if kind == 2 {
			return Ok((input, Self::CleanAll));
		}
		let (input, account) = Vec::<u8>::unpack(input, depth)?;
		let account = tg::Id::from_slice(&account)
			.and_then(Account::try_from)
			.map_err(|_| fdbt::PackError::Message("invalid usage account".into()))?;
		match kind {
			0 => {
				// The original put keys stored a byte string in place of the two integers.
				let Ok((input, kind)) = i32::unpack(input, depth) else {
					let (input, bytes) = Vec::<u8>::unpack(input, depth)?;
					let permissions = tangram_serialize::from_slice(&bytes).map_err(|_| {
						fdbt::PackError::Message("invalid storage permissions".into())
					})?;
					let (input, touched_at) = i64::unpack(input, depth)?;
					return Ok((
						input,
						Self::LegacyPut {
							account,
							bytes,
							permissions,
							touched_at,
						},
					));
				};
				let (input, bits) = u16::unpack(input, depth)?;
				let permissions = match kind {
					1 => u8::try_from(bits)
						.ok()
						.and_then(object::Set::from_bits)
						.map(Set::Object),
					3 => process::Set::from_bits(bits).map(Set::Process),
					_ => None,
				}
				.ok_or_else(|| fdbt::PackError::Message("invalid storage permissions".into()))?;
				let (input, touched_at) = i64::unpack(input, depth)?;
				Ok((
					input,
					Self::Put {
						account,
						permissions,
						touched_at,
					},
				))
			},
			1 => Ok((input, Self::Clean(account))),
			3 => {
				let (input, touched_at) = i64::unpack(input, depth)?;
				Ok((
					input,
					Self::Propagate {
						account,
						touched_at,
					},
				))
			},
			_ => Err(fdbt::PackError::Message("invalid usage update kind".into())),
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn put_packs_the_permission_kind_and_bits() {
		let account = Account::User(tg::user::Id::new());
		for (permissions, kind, bits) in [
			(Set::Object(object::Set::empty()), 1i32, 0u16),
			(Set::Object(object::Set::SUBTREE), 1, 2),
			(Set::Process(process::Set::PARENT), 3, 1 << 10),
			(Set::Process(process::Set::all()), 3, 0x7ff),
		] {
			let put = UsageKind::Put {
				account: account.clone(),
				permissions,
				touched_at: 42,
			};
			let bytes = fdbt::pack(&put);
			assert_eq!(
				bytes,
				fdbt::pack(&(0i32, account.id().to_bytes().as_ref(), kind, bits, 42i64))
			);
			assert_eq!(fdbt::unpack::<UsageKind>(&bytes).unwrap(), put);
		}
	}

	#[test]
	fn put_rejects_unknown_permission_kinds_and_bits() {
		let account = Account::User(tg::user::Id::new());
		for (kind, bits) in [(2i32, 1u16), (1, 4), (1, 256), (3, 1 << 11)] {
			let bytes = fdbt::pack(&(0i32, account.id().to_bytes().as_ref(), kind, bits, 42i64));
			assert!(fdbt::unpack::<UsageKind>(&bytes).is_err());
		}
	}

	#[test]
	fn legacy_put_preserves_the_original_key() {
		let account = Account::User(tg::user::Id::new());
		let permissions = Set::Process(process::Set::all());
		let bytes = tangram_serialize::to_vec(&permissions).unwrap();
		let key = fdbt::pack(&(
			0i32,
			account.id().to_bytes().as_ref(),
			bytes.as_slice(),
			42i64,
		));
		let kind = fdbt::unpack::<UsageKind>(&key).unwrap();
		assert_eq!(fdbt::pack(&kind), key);
		assert_eq!(
			kind,
			UsageKind::LegacyPut {
				account,
				bytes,
				permissions,
				touched_at: 42
			}
		);
	}
}
