use {super::new_index, tangram_client::prelude::*, tangram_index::prelude::*};

#[tokio::test]
async fn process_location_survives_partial_and_finished_updates() {
	for location in ["local(a)", "remote(a)"] {
		let (_dir, index) = new_index();
		let id = tg::process::Id::new();
		let command = tg::command::Id::new(b"command");
		let location = location.parse::<tg::Location>().unwrap();
		let mut process = tangram_index::process::put::Arg {
			account: None,
			boot: None,
			cached: false,
			captures: tangram_index::capture::Captures::default(),
			children: None,
			command: Some(vec![command.clone().into()]),
			command_id: command.clone().into(),
			data: None,
			error: None,
			id: id.clone(),
			location: None,
			log: None,
			metadata: tg::process::Metadata::default(),
			name: tg::Name::default(),
			output: None,
			parent: None,
			parent_process: None,
			permissions: Vec::new(),
			principal: tg::Principal::Process(id.clone()),
			queue: None,
			sandbox: None,
			sequence: 0,
			storage: tg::process::storage::Set::NODE,
			strict: false,
			time_to_touch: std::time::Duration::from_secs(60),
			touched_at: 1,
		};
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutProcess(Box::new(process.clone()))],
		};
		index.write(arg).await.unwrap().unwrap();

		// A location-only update must be written even when the touch interval has not elapsed.
		process.location = Some(location.clone());
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutProcess(Box::new(process.clone()))],
		};
		index.write(arg).await.unwrap().unwrap();
		let (indexed, data) = index.try_get_process_with_data(&id).await.unwrap().unwrap();
		assert_eq!(indexed.location, Some(location.clone()));
		assert!(data.is_none());

		process.location = None;
		process.data = Some(
			deser_value::from_value(&deser_value::value!({
				"command": command.to_string(),
				"created_at": 1,
				"finished_at": 2,
				"host": "builtin",
				"id": process.id.to_string(),
				"sandbox": tg::sandbox::Id::new().to_string(),
				"status": "finished",
			}))
			.unwrap(),
		);
		for data in [process.data.clone(), None] {
			process.data = data;
			let arg = tangram_index::write::Arg {
				writes: vec![tangram_index::Write::PutProcess(Box::new(process.clone()))],
			};
			let arg = tangram_index::write::Arg::deserialize(&arg.serialize().unwrap()).unwrap();
			index.write(arg).await.unwrap().unwrap();
			let (indexed, data) = index.try_get_process_with_data(&id).await.unwrap().unwrap();
			assert_eq!(indexed.location, Some(location.clone()));
			assert!(data.unwrap().status.is_finished());
		}
	}
}

#[tokio::test]
async fn sandbox_location_survives_partial_and_destroyed_updates() {
	for location in ["local(a)", "remote(a)"] {
		let (_dir, index) = new_index();
		let id = tg::sandbox::Id::new();
		let location = location.parse::<tg::Location>().unwrap();
		let mut sandbox = tangram_index::sandbox::put::Arg {
			account: None,
			created_at: 1,
			data: None,
			id: id.clone(),
			location: Some(location.clone()),
			permissions: Vec::new(),
			principal: tg::Principal::Sandbox(id.clone()),
			process: None,
			processes: None,
			queue: None,
			runner: None,
			scheduler: None,
			sequence: 0,
			stopped_boot: None,
			stopped_usage: None,
			touched_at: 1,
		};
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutSandbox(Box::new(sandbox.clone()))],
		};
		index.write(arg).await.unwrap().unwrap();
		let indexed = index.try_get_sandbox(&id).await.unwrap().unwrap();
		assert_eq!(indexed.location, Some(location.clone()));
		assert!(indexed.data.is_none());

		sandbox.location = None;
		sandbox.data = Some(
			deser_value::from_value(&deser_value::value!({
				"data": { "id": id.to_string(), "status": "destroyed", "time_to_live": null },
			}))
			.unwrap(),
		);
		for data in [sandbox.data.clone(), None] {
			sandbox.data = data;
			let arg = tangram_index::write::Arg {
				writes: vec![tangram_index::Write::PutSandbox(Box::new(sandbox.clone()))],
			};
			let arg = tangram_index::write::Arg::deserialize(&arg.serialize().unwrap()).unwrap();
			index.write(arg).await.unwrap().unwrap();
			let indexed = index.try_get_sandbox(&id).await.unwrap().unwrap();
			assert_eq!(indexed.location, Some(location.clone()));
			let data = indexed.data.unwrap();
			assert_eq!(data.location, Some(location.clone()));
			assert!(data.data.status.is_destroyed());
		}
	}
}
