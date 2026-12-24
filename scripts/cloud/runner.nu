# Register once, then run the remote runner in the foreground.
def main [
	--bootstrap # Use the caller’s environment when invoked through Tangram.
] {
	let build_args = ['build', '--locked', '--release', '--all-features', '--bin', 'tangram']
	cargo ...$build_args
	let target = cargo metadata --locked --format-version 1 --no-deps | from json | get target_directory
	let tangram = $target | path join release tangram

	# Register the runner once.
	let config_path = '.tangram/cloud/runner.json'
	if not ($config_path | path exists) {
		let created = ^$tangram --config $config_path --url http://127.0.0.1:8476 runner create | from json
		{
			version_check: { enabled: false },
			remotes: {
				entries: {
					default: { token: $created.token.string, url: 'http://127.0.0.1:8476' },
				}
			},
			runner: {
				id: $created.data.id,
				remote: 'default',
				token: $created.token.string,
			},
			vfs: false,
		} | to json | save $config_path
	}

	# Name the data directory .tangram so that std's wrapper can find the store on macOS.
	exec $tangram --config $config_path --directory .tangram/cloud/runner/.tangram serve
}
