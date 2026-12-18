# Configure the local cloud server and run it in the foreground.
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

	let config = {
		advanced: {
			disable_version_check: true,
			multi_server: true,
		},
		database: {
			kind: 'postgres',
			read: {
				url: 'postgres://postgres@127.0.0.1:5432/tangram_cloud?sslmode=disable',
			},
			write: {
				url: 'postgres://postgres@127.0.0.1:5432/tangram_cloud?sslmode=disable',
			},
		},
		checkouts: false,
		http: {
			listeners: [{ url: 'http://127.0.0.1:8476' }],
		},
		index: {
			cluster: ('.tangram/cloud/fdb.cluster' | path expand),
			instance: 'tangram_cloud/',
			kind: 'fdb',
		},
		indexer: {
			id: (open --raw .tangram/cloud/indexer | str trim),
			queue: { durable: true },
		},
		instance: 'tangram_cloud',
		messenger: {
			kind: 'nats',
			url: 'nats://127.0.0.1:4222',
		},
		cache: {
			addr: '127.0.0.1:9042',
			keyspace: 'tangram_cloud',
			kind: 'scylla',
		},
		remotes: {},
		roles: [api indexer scheduler],
		scheduler: { durable: true, id: 'sch_0000000000000000000000000000' },
		vfs: false,
	}
	$config | to json | save -f .tangram/cloud/server.json
	exec $tangram --config .tangram/cloud/server.json --directory .tangram/cloud/server serve
}
