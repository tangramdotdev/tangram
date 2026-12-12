use {std::collections::BTreeSet, tangram_client::prelude::*};

pub fn update_process_value_tokens(
	data: &mut tg::value::Data,
	update: &mut impl FnMut(&mut tg::authorization::Tokens, &tg::object::Id),
) {
	match data {
		tg::value::Data::Array(array) => {
			for value in array {
				update_process_value_tokens(value, update);
			}
		},
		tg::value::Data::Bool(_)
		| tg::value::Data::Bytes(_)
		| tg::value::Data::Null
		| tg::value::Data::Number(_)
		| tg::value::Data::Placeholder(_)
		| tg::value::Data::Secret(_)
		| tg::value::Data::String(_) => {},
		tg::value::Data::Map(map) => {
			for value in map.values_mut() {
				update_process_value_tokens(value, update);
			}
		},
		tg::value::Data::Module(module) => {
			update_process_module_tokens(module, update);
		},
		tg::value::Data::Mutation(mutation) => match mutation {
			tg::mutation::Data::Append { values } | tg::mutation::Data::Prepend { values } => {
				for value in values {
					update_process_value_tokens(value, update);
				}
			},
			tg::mutation::Data::Merge { value } => {
				for value in value.values_mut() {
					update_process_value_tokens(value, update);
				}
			},
			tg::mutation::Data::Prefix { template, .. }
			| tg::mutation::Data::Suffix { template, .. } => {
				update_wait_template_tokens(template, update);
			},
			tg::mutation::Data::Set { value } | tg::mutation::Data::SetIfUnset { value } => {
				update_process_value_tokens(value, update);
			},
			tg::mutation::Data::Unset => {},
		},
		tg::value::Data::Object(object) => update(&mut object.options.tokens, &object.node),
		tg::value::Data::Template(template) => {
			update_wait_template_tokens(template, update);
		},
	}
}

pub fn update_wait_template_tokens(
	template: &mut tg::template::Data,
	update: &mut impl FnMut(&mut tg::authorization::Tokens, &tg::object::Id),
) {
	for component in &mut template.components {
		if let tg::template::data::Component::Artifact(artifact) = component {
			update(&mut artifact.options.tokens, &artifact.node.clone().into());
		}
	}
}

pub fn update_process_module_tokens(
	module: &mut tg::module::Data,
	update: &mut impl FnMut(&mut tg::authorization::Tokens, &tg::object::Id),
) {
	let mut objects = BTreeSet::new();
	module.children(&mut objects);
	if let Some(id) = objects.first() {
		update(&mut module.referent.options.tokens, id);
	} else {
		module.referent.options.clear_location_and_tokens();
	}
}

pub fn update_process_error_tokens(
	data: &mut tg::error::Data,
	update: &mut impl FnMut(&mut tg::authorization::Tokens, &tg::object::Id),
) {
	if let Some(diagnostics) = &mut data.diagnostics {
		for diagnostic in diagnostics {
			if let Some(location) = &mut diagnostic.location {
				update_process_module_tokens(&mut location.module, update);
			}
		}
	}
	for location in data
		.location
		.iter_mut()
		.chain(data.stack.iter_mut().flatten())
	{
		if let tg::error::data::File::Module(module) = &mut location.file {
			update_process_module_tokens(module, update);
		}
	}
	if let Some(source) = &mut data.source {
		match &mut source.node {
			tg::Either::Left(error) => update_process_error_tokens(error, update),
			tg::Either::Right(id) => {
				update(&mut source.options.tokens, &id.clone().into());
			},
		}
	}
}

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
	if let Some(children) = &data.children {
		let mut ids = BTreeSet::new();
		for child in children {
			if !ids.insert(&child.process.node) {
				return Err(tg::error!("the process children must be unique"));
			}
		}
	}

	Ok(())
}
