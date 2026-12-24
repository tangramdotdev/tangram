use ../../util/test.nu *

# Reading the log of a finished remote process requires access to its log objects.

let root_token = random chars

# The remote authenticates users,  schedules work but holds no runner role, so the build can only complete by way of the separate runner.
let remote = server spawn --name remote --cloud --config {
	multi_server: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
}

let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [indexer runner],
	runner: { id: $created.data.id, remote: 'default', token: $created.token.string },
}

let alice = tg --url $remote.url login --raw --name alice | from json
let eve = tg --url $remote.url login --raw --name eve | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Alice builds a process on the runner that writes to both stdout and stderr.
let path = artifact {
	tangram.ts: '
		export default function () {
			console.log("loghello");
			console.error("logerror");
			return 0;
		}
	'
}
let process = tg --url $local.url build --remote --detach $path | referent node
success (tg --url $remote.url --token $alice.token wait $process | complete)
tg --url $remote.url --token $alice.token index

# Wait for the process to finish with its log blob.
tg --url $remote.url --token $alice.token index

# The owner reads the finished log across servers. Each of the process's streams is written to the corresponding stream of the log command.
let owner = tg --url $local.url log --no-timeout $process | complete
success $owner "the owner must read the finished log of a process run by the runner."
snapshot --normalize $owner.stdout '
	loghello

'
assert ($owner.stderr | str contains 'logerror') "the owner must read the finished stderr."

# Eve needs permission to read the log objects.
tg --url $remote.url --token $alice.token grant $eve.user.id process_node $process | ignore
let node_only = tg --url $remote.url --token $eve.token log $process | complete
failure $node_only
tg --url $remote.url --token $alice.token grant $eve.user.id process_node_log_objects $process | ignore
tg --url $remote.url --token $alice.token index
let log = tg --url $remote.url --token $eve.token log $process | complete
success $log
assert equal $log.stdout $owner.stdout
assert ($log.stderr | str contains 'logerror')
