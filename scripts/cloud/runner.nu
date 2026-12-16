# Register once, then run the remote runner in the foreground.
def main [
	--bootstrap # Build with Cargo alone, instead of compiling the dependencies in sandboxes with the rustc proxy, which requires a running server.
] {
	let build_args = ['build', '--release', '--all-features', '--bin', 'tangram']
	if $bootstrap {
		cargo ...$build_args
	} else {
		tg run --build ./build.tg.ts#dev -- cargo ...$build_args
	}
	let target = cargo metadata --format-version 1 --no-deps | from json | get target_directory
	let tangram = $target | path join release tangram

	# Register the runner once.
	let config_path = '.tangram/cloud/runner.json'
	if not ($config_path | path exists) {
		let created = ^$tangram --config $config_path --url http://127.0.0.1:8476 runner create | from json
		{
			advanced: { disable_version_check: true },
			remotes: {
				default: { token: $created.token.token, url: 'http://127.0.0.1:8476' },
			},
			runner: {
				id: $created.data.id,
				remote: 'default',
				token: $created.token.token,
			},
			vfs: false,
		} | to json | save $config_path
	}

	# Name the data directory .tangram so that std's wrapper can find the store on macOS.
	exec $tangram --config $config_path --directory .tangram/cloud/runner/.tangram serve
}
