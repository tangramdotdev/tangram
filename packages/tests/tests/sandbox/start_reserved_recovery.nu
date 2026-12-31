use ../../util/test.nu *

# A scheduler that crashes after it reserved the next boot of a stopped sandbox for a start and before it holds the boot recovers the reserved boot when it starts again, so that the sandbox starts at its next boot with its files without another start.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true, runner_ttl: 2 },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", scheduler_ttl: 1, token: $created.token.string },
}
let socket = $remote.url | str replace 'http+unix://' '' | url decode | path expand

let path = artifact {
	tangram.ts: '
		export function write() {
			return tg.command({
				args: ["-ec", "echo hello > ${TMPDIR:-/tmp}/file"],
				executable: "/bin/sh",
				host: tg.host.current,
			});
		}
		export function read() {
			return tg.command({
				args: ["-ec", "read -r line < ${TMPDIR:-/tmp}/file; echo \"$line\""],
				executable: "/bin/sh",
				host: tg.host.current,
			});
		}
	',
}
let id = checkin push $remote $path --token $root_token
let write = tg --url $remote.url --token $root_token build $'($id)#write'
let read = tg --url $remote.url --token $root_token build $'($id)#read'

# Create a sandbox with a file, and stop it.
let sandbox = tg --url $remote.url --token $root_token sandbox create --wait | referent node
success (tg --url $remote.url --token $root_token run $'--sandbox=($sandbox)' $write | complete) "the write should succeed"
tg --url $remote.url --token $root_token sandbox stop --wait $sandbox

# Start the sandbox, and kill the scheduler's server after the scheduler reserves the next boot and before it holds the boot.
let enqueue = checkpoint watch scheduler.sandbox.reserved --params { sandbox: $sandbox } --token $root_token --url $remote.url
let start = job spawn {
	let id = job id
	try { http post --allow-errors --max-time 30sec --headers { Authorization: $'Bearer ($root_token)' } --unix-socket $socket --content-type application/json $'http://localhost/sandboxes/($sandbox)/start' '{}' } catch { null } | ignore
	0 | job send --tag $id 0
}
checkpoint wait $enqueue | ignore
let pid = server_pid $remote.directory
kill --signal 9 $pid
wait_for_exit $pid
job recv --tag $start --timeout 30sec | ignore

# Start the scheduler's server again. The scheduler recovers the reserved boot, and the sandbox starts.
let remote = server start $remote
success (timeout 30s tg --url $remote.url --token $root_token sandbox status --until started $sandbox | complete) "the recovered boot should start"
let output = tg --url $remote.url --token $root_token run $'--sandbox=($sandbox)' $read | complete
success $output "the read should succeed"
assert ($output.stdout | str contains 'hello') "the file should survive the crash"
tg --url $remote.url --token $root_token sandbox destroy $sandbox
