use tangram_client::prelude::*;

impl crate::Output for tg::runner::control::ClientMessage {
	fn is_request(&self) -> bool {
		matches!(self, Self::Request(_))
	}

	fn id(&self) -> Option<&str> {
		match self {
			Self::Ack(_) | Self::Notification(_) => None,
			Self::Request(request) => Some(&request.id),
			Self::Response(response) => Some(&response.id),
		}
	}
}

impl crate::Input<tg::runner::control::ServerMessage> for tg::runner::control::ClientMessage {
	fn kind(&self) -> crate::InputKind<'_> {
		match self {
			Self::Ack(ack) => crate::InputKind::Ack { id: &ack.id },
			Self::Request(request) => crate::InputKind::Message {
				id: Some(&request.id),
			},
			Self::Notification(_) => crate::InputKind::Message { id: None },
			Self::Response(response) => crate::InputKind::Response { id: &response.id },
		}
	}

	fn create_ack_message(id: String) -> tg::runner::control::ServerMessage {
		tg::runner::control::ServerMessage::Ack(tg::runner::control::ServerAck { id })
	}
}

impl crate::Output for tg::runner::control::ServerMessage {
	fn is_request(&self) -> bool {
		matches!(self, Self::Request(_))
	}

	fn id(&self) -> Option<&str> {
		match self {
			Self::Ack(_) | Self::Heartbeat(_) => None,
			Self::Request(request) => Some(&request.id),
			Self::Response(response) => Some(&response.id),
		}
	}
}

impl crate::Input<tg::runner::control::ClientMessage> for tg::runner::control::ServerMessage {
	fn kind(&self) -> crate::InputKind<'_> {
		match self {
			Self::Heartbeat(_) => crate::InputKind::Message { id: None },
			Self::Ack(ack) => crate::InputKind::Ack { id: &ack.id },
			Self::Request(request) => crate::InputKind::Message {
				id: Some(&request.id),
			},
			Self::Response(response) => crate::InputKind::Response { id: &response.id },
		}
	}

	fn create_ack_message(id: String) -> tg::runner::control::ClientMessage {
		tg::runner::control::ClientMessage::Ack(tg::runner::control::ClientAck { id })
	}
}

/// The runner's decisions for logical offers across control connections.
/// A relay can acknowledge a control response before the scheduler has
/// received it. Only a later scheduler heartbeat can retire the decision.
#[derive(Default)]
pub struct Answers {
	entries: std::collections::HashMap<String, Decision>,
	ttl: std::time::Duration,
}

struct Decision {
	answer: tg::runner::control::Answer,
	// The first heartbeat sent after making this decision, on the current connection.
	index: u64,
	retired: Option<tokio::time::Instant>,
}

impl Answers {
	pub fn reconnect(&mut self, ttl: std::time::Duration) {
		self.ttl = ttl;
		for decision in self.entries.values_mut() {
			decision.index = 1;
		}
	}

	#[must_use]
	pub fn get(&self, offer: &str) -> Option<tg::runner::control::Answer> {
		self.entries.get(offer).map(|decision| decision.answer)
	}

	pub fn record(&mut self, offer: String, index: u64, answer: tg::runner::control::Answer) {
		self.entries.insert(
			offer,
			Decision {
				answer,
				index,
				retired: None,
			},
		);
	}

	pub fn heartbeat(&mut self, heartbeat: &tg::runner::control::HeartbeatServerNotification) {
		let now = tokio::time::Instant::now();
		self.entries.retain(|offer, decision| {
			if heartbeat.index < decision.index || heartbeat.offers.contains(offer) {
				return true;
			}
			// Keep a short tombstone for delayed requests. An outstanding
			// decision never expires while the scheduler reserves the boot.
			let retired = *decision.retired.get_or_insert(now);
			now < retired + self.ttl
		});
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	#[test]
	fn reconnect_preserves_unconfirmed_answers() {
		use tg::runner::control::{Answer, HeartbeatServerNotification};
		let mut answers = Answers::default();
		answers.record("a".into(), 3, Answer::Yes);
		answers.heartbeat(&HeartbeatServerNotification {
			index: 2,
			offers: std::collections::BTreeSet::default(),
		});
		assert_eq!(answers.get("a"), Some(Answer::Yes));
		answers.reconnect(std::time::Duration::ZERO);
		answers.heartbeat(&HeartbeatServerNotification {
			index: 1,
			offers: ["a".into()].into(),
		});
		assert_eq!(answers.get("a"), Some(Answer::Yes));
		answers.heartbeat(&HeartbeatServerNotification {
			index: 2,
			offers: std::collections::BTreeSet::default(),
		});
		assert_eq!(answers.get("a"), None);
	}
}
