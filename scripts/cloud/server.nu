# Configure the local cloud server and run it in the foreground.
def main [
	--bootstrap # Use the caller’s environment when invoked through Tangram.
] {
	let build_args = ['build', '--locked', '--release', '--all-features', '--bin', 'tangram']
	cargo ...$build_args
	let target = cargo metadata --locked --format-version 1 --no-deps | from json | get target_directory
	let tangram = $target | path join release tangram

	let config = {
		multi_server: true,
		version_check: { enabled: false },
		database: {
			kind: 'postgres',
			read: {
				url: 'postgres://postgres@127.0.0.1:5432/tangram_cloud?sslmode=disable',
			},
			write: {
				url: 'postgres://postgres@127.0.0.1:5432/tangram_cloud?sslmode=disable',
			},
		},
		checkout: { enabled: false },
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
			archive_queue: { durable: true },
			index_queue: { default: { durable: true }, priority: { durable: true } },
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
		remotes: { entries: {} },
		roles: [api indexer scheduler],
		scheduler: { durable: true, id: 'sch_0000000000000000000000000000' },
		vfs: false,
	}
	$config | to json | save -f .tangram/cloud/server.json
	exec $tangram --config .tangram/cloud/server.json --directory .tangram/cloud/server serve
}
