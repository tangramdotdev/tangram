use {tangram_client::prelude::*, tangram_server_core::Session};

pub(crate) struct LeaseGuard {
	id: tg::process::Id,
	lease: Option<tg::process::Lease>,
	location: Option<tg::location::Arg>,
	session: Session,
}

impl LeaseGuard {
	#[must_use]
	pub fn new(session: &Session, output: &tg::process::spawn::Output) -> Option<Self> {
		let lease = output.lease?;
		let id = output.process.as_ref().right()?.clone();
		let location = output.location.clone().map(Into::into);
		Some(Self::with_lease(session, id, lease, location))
	}

	#[must_use]
	pub(super) fn with_lease(
		session: &Session,
		id: tg::process::Id,
		lease: tg::process::Lease,
		location: Option<tg::location::Arg>,
	) -> Self {
		Self {
			id,
			lease: Some(lease),
			location,
			session: session.clone(),
		}
	}

	pub(super) fn into_lease(mut self) -> tg::process::Lease {
		self.lease.take().unwrap()
	}

	pub fn disarm(&mut self) {
		self.lease.take();
	}
}

impl Drop for LeaseGuard {
	fn drop(&mut self) {
		let Some(lease) = self.lease.take() else {
			return;
		};
		if !self.session.releases_leases_on_disconnect() {
			return;
		}
		let arg = tg::process::cancel::Arg {
			lease,
			location: self.location.clone(),
		};
		let id = self.id.clone();
		let session = self.session.clone();
		tokio::spawn(async move {
			if let Err(error) = session
				.cancel_process(&tg::Either::Right(id.clone()), arg)
				.await
			{
				tracing::warn!(error = %error.trace(), process = %id, "failed to release the process lease");
			}
		});
	}
}
