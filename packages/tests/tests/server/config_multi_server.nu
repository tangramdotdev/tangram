use ../../util/test.nu *

# Reject incompatible settings before trying to connect to the cloud databases.
let directory = mktemp --directory
let path = $directory | path join 'config.json'
let server = $directory | path join 'server'
let config = {
	multi_server: true,
	cache: { kind: scylla, addr: '127.0.0.1:9042', keyspace: test },
	checkout: { enabled: false },
	database: { kind: postgres },
	index: { kind: fdb },
	messenger: { kind: nats },
	roles: [api],
}
for case in [
	{ settings: { database: { kind: sqlite } }, message: 'postgres database' }
	{ settings: { index: { kind: lmdb } }, message: 'FDB index' }
	{ settings: { cache: { kind: lmdb } }, message: 'scylla cache' }
	{ settings: { messenger: { kind: memory } }, message: 'NATS messenger' }
	{ settings: { roles: [api runner] }, message: 'runner role' }
	{ settings: { checkout: { enabled: true } }, message: 'checkouts must be disabled' }
	{ settings: { vfs: true }, message: 'VFS requires checkouts' }
] {
	$config | merge $case.settings | to json | save -f $path
	let output = tangram -c $path -d $server serve | complete
	failure $output
	assert ($output.stderr | str contains $case.message) $output.stderr
}
