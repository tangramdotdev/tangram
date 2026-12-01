use {
	tangram_client::prelude::*,
	tangram_tests_util::{Config, cli::Server},
};

#[tokio::test]
async fn a_server_serves_requests_after_a_crash() -> tg::Result<()> {
	let mut server = Server::start(env!("CARGO_BIN_EXE_tangram"), Config::new()).await?;
	server.client()?.health(tg::health::Arg::default()).await?;
	server.kill().await?;
	server.restart().await?;
	server.client()?.health(tg::health::Arg::default()).await?;
	server.stop().await?;

	Ok(())
}

/// A spawn reports the sandbox launcher's failure when the `tangram` binary is replaced while the server runs, such as by an upgrade, with a binary that cannot launch a sandbox.
#[tokio::test]
async fn a_spawn_reports_the_sandbox_launch_failure() -> tg::Result<()> {
	// Start a server from a copy of the binary that the test can replace, without warm sandboxes, so that the spawn runs the launcher.
	let temp = tangram_tests_util::Temp::new()
		.map_err(|error| tg::error!(!error, "failed to create the directory"))?;
	let original = env!("CARGO_BIN_EXE_tangram");
	let tangram = temp.path().join("tangram");
	std::fs::copy(original, &tangram)
		.map_err(|error| tg::error!(!error, "failed to copy the binary"))?;
	let mut config = Config::new();
	config.merge(serde_json::json!({ "runner": { "sandbox_pool_size": 0 } }));
	let server = Server::start(&tangram, config).await?;

	// Create a command.
	let contents = serde_json::to_string("#!/bin/sh\nexit 0\n").unwrap();
	let blob = server
		.tg(
			None,
			["put", "--no-tokens", &format!("tg.blob({contents})")],
		)
		.await?;
	let file = server
		.tg(
			None,
			[
				"put",
				"--no-tokens",
				&format!(r#"tg.file({{"contents":{blob},"executable":true}})"#),
			],
		)
		.await?;
	let os = if std::env::consts::OS == "macos" {
		"darwin"
	} else {
		std::env::consts::OS
	};
	let host = format!("{}-{os}", std::env::consts::ARCH);
	let value = format!(r#"tg.command({{"executable":{{"artifact":{file}}},"host":"{host}"}})"#);
	let command = server.tg(None, ["put", "--no-tokens", &value]).await?;

	// Replace the binary with one whose sandbox launcher fails and that otherwise runs the original binary.
	let script = format!(
		"#!/bin/sh\nif [ \"$1 $2\" = \"sandbox run\" ]; then\n\techo \"the launcher failed\" >&2\n\texit 2\nfi\nexec {original} \"$@\"\n"
	);
	let replacement = temp.path().join("replacement");
	std::fs::write(&replacement, script)
		.map_err(|error| tg::error!(!error, "failed to write the replacement"))?;
	std::fs::set_permissions(
		&replacement,
		std::os::unix::fs::PermissionsExt::from_mode(0o755),
	)
	.map_err(|error| tg::error!(!error, "failed to set the replacement's permissions"))?;
	std::fs::rename(&replacement, &tangram)
		.map_err(|error| tg::error!(!error, "failed to replace the binary"))?;

	// The spawn fails with the launcher's failure.
	let output = server
		.output(None, ["run", "--cached=false", "--sandbox", &command])
		.await?;
	let stderr = String::from_utf8_lossy(&output.stderr);
	assert!(!output.status.success(), "the run should fail");
	assert!(
		stderr.contains("the launcher failed"),
		"the error should include the launcher's failure: {stderr}"
	);

	server.stop().await?;

	Ok(())
}
