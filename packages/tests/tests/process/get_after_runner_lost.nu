use ../../util/test.nu *

# Getting a process whose runner is gone must return the record the index already
# has. The get races the index against a control request to the runner, and when
# the index answers first with a process it has not yet seen finish, it blocks on
# a runner that will never answer. The control request timeout and the runner ttl are an hour, so
# that a get that blocks on the runner does not finish within the test's time limit.

let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token } },
	control: { request_timeout: 3600 },
	roles: [api indexer scheduler],
	scheduler: {
		runner_ttl: 3600,
	},
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: {
		entries: {
			default: {
				token: $created.token.string,
				trusted: true,
				url: $remote.url,
			},
		}
	},
	runner: {
		capacity: { cpus: 1, memory: 1_073_741_824 },
		overcommit: { cpu: 1 },
		id: $created.data.id,
		remote: "default",
		token: $created.token.string,
	},
}
let local = server spawn --name local --config {
	remotes: {
		entries: {
			default: {
				token: $root_token,
				url: $remote.url,
			},
		}
	},
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			await tg.sleep(120);
		}
	'
}

let id = tg --url $local.url build --wait --remote --detach $path | referent node
let started = tg --url $remote.url --token $root_token get $id | from json
assert ($started.status == 'started') "the process must be started"

# Ensure the index has the started process before losing the runner.
tg --url $remote.url --token $root_token index
let indexed = tg --url $remote.url --token $root_token get $id | from json
assert equal $indexed.status started

# Lose the runner. The index keeps the started process until the scheduler expires
# its heartbeat, so the get has an answer to give the whole time.
kill --signal 9 $runner.pid

let process = tg --url $remote.url --token $root_token get $id | from json
assert ($process.command == $started.command) "the get must return the process"
assert ($process.status == 'started') "the get must return the indexed process state"
