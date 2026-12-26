use {
	std::net::TcpListener,
	tangram_client::prelude::*,
	tangram_tests_util::{Config, Instance, instance, server::Server},
};

#[tokio::test]
async fn a_server_serves_requests_after_a_restart() -> tg::Result<()> {
	let mut server = Server::start(Config::new()).await?;
	server.client()?.health(tg::health::Arg::default()).await?;
	server.restart().await?;
	server.client()?.health(tg::health::Arg::default()).await?;
	server.stop().await?;

	Ok(())
}

#[tokio::test]
async fn failed_startup_releases_the_server_directory() -> tg::Result<()> {
	let instance = Instance::local(instance::Arg::default())?;

	// Fail to bind the HTTP listener after the indexer and scheduler have started.
	let listener = TcpListener::bind("127.0.0.1:0").unwrap();
	let url = format!("http://{}", listener.local_addr().unwrap());
	let mut config = instance.config(None)?;
	config.merge(deser_value::value!({ "http": { "listeners": [{ "url": url }] } }));
	let Err(error) = Server::start_with_instance(&instance, config).await else {
		panic!("the server started on an occupied port");
	};
	assert!(error.trace().to_string().contains("failed to listen"));

	// Start a server in the same directory without leaving the runtime.
	let server = Server::start_with_instance(&instance, instance.config(None)?).await?;
	server.stop().await?;

	Ok(())
}
