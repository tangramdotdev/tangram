use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Log out.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;

	// Resolve the location, which is the default remote if there is one, or else this server.
	let location = if let Some(location) = args.location.get() {
		location
	} else {
		let remote = tg::remote::Selector::Name("default".to_owned());
		let arg = tg::remote::get::Arg::default();
		let default = client
			.try_get_remote(&remote, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the default remote"))?;
		let location = if default.is_some() {
			tg::Location::Remote(tg::location::Remote {
				name: "default".to_owned(),
				region: None,
			})
		} else {
			tg::Location::Local(tg::location::Local::default())
		};
		location.into()
	};

	// Verify that the principal at the location is a user.
	let arg = tg::whoami::Arg {
		location: Some(location.clone()),
	};
	let principal = client
		.whoami(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to get the principal"))?;
	if !principal.is_user() {
		return Err(tg::error!(%principal, "not logged in as a user"));
	}

	// Log out, and delete the token if the location is this server.
	let local = location
		.to_location()
		.is_some_and(|location| location.is_local());
	let arg = tg::user::logout::Arg {
		location: Some(location),
	};
	client
		.logout(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to log out"))?;
	if local {
		cli.delete_token()?;
	}

	Ok(())
}
