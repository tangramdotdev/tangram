use {std::collections::BTreeSet, tangram_client::prelude::*};

#[must_use]
pub fn mask_process_metadata_with_permissions(
	metadata: &tg::process::Metadata,
	permissions: tg::authorization::permission::Set,
) -> Option<tg::process::Metadata> {
	let mut output = tg::process::Metadata::default();
	let mut authorized = false;

	if permissions.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::Node,
	)) {
		authorized = true;
	}

	if permissions.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::Subtree,
	)) {
		output.subtree.count = metadata.subtree.count;
		output.subtree.depth = metadata.subtree.depth;
		authorized = true;
	}

	if permissions.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::SubtreeCommandObjects,
	)) {
		output.node.command_objects = metadata.node.command_objects.clone();
		output.subtree.command_objects = metadata.subtree.command_objects.clone();
		authorized = true;
	} else if permissions.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::NodeCommandObjects,
	)) {
		output.node.command_objects = metadata.node.command_objects.clone();
		authorized = true;
	}

	if permissions.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::SubtreeErrorObjects,
	)) {
		output.node.error_objects = metadata.node.error_objects.clone();
		output.subtree.error_objects = metadata.subtree.error_objects.clone();
		authorized = true;
	} else if permissions.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::NodeErrorObjects,
	)) {
		output.node.error_objects = metadata.node.error_objects.clone();
		authorized = true;
	}

	if permissions.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::SubtreeLogObjects,
	)) {
		output.node.log_objects = metadata.node.log_objects.clone();
		output.subtree.log_objects = metadata.subtree.log_objects.clone();
		authorized = true;
	} else if permissions.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::NodeLogObjects,
	)) {
		output.node.log_objects = metadata.node.log_objects.clone();
		authorized = true;
	}

	if permissions.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::SubtreeOutputObjects,
	)) {
		output.node.output_objects = metadata.node.output_objects.clone();
		output.subtree.output_objects = metadata.subtree.output_objects.clone();
		authorized = true;
	} else if permissions.contains(tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::NodeOutputObjects,
	)) {
		output.node.output_objects = metadata.node.output_objects.clone();
		authorized = true;
	}

	if !authorized {
		return None;
	}

	Some(output)
}

pub fn validate_process_data(data: &tg::process::Data) -> tg::Result<()> {
	if data.status != tg::process::Status::Finished {
		return Err(tg::error!("expected a finished process"));
	}
	Ok(())
}

pub fn validate_process_children(children: &[tg::process::data::Child]) -> tg::Result<()> {
	let mut ids = BTreeSet::new();
	for child in children {
		if !ids.insert(&child.process.node) {
			return Err(tg::error!("the process children must be unique"));
		}
	}

	Ok(())
}
