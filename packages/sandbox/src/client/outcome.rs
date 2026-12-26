#[derive(Clone, Debug, deser::Deserialize, deser::Serialize)]
pub struct Outcome {
	pub status: u8,
}
