use ../../util/test.nu *

# Local sandbox operations succeed on the runner without borrowing the runner's authority.
let root_token = random chars
let remote = server spawn --name remote --config {
	verification: { permissions: { searches: { unnamed: true } } },
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	verification: { permissions: { searches: { unnamed: true } } },
	checkpoints: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let path = artifact {
	tangram.ts: '
		export default async function () {
			const child = await tg.spawn`printf local`.stdio("pipe");
			const [text, outcome] = await Promise.all([child.stdout.text(), child.wait()]);
			tg.assert(text === "local" && outcome.exit === 0);
			return "ok";
		}
	',
}
let id = checkin push $remote $path --token $root_token
let output = timeout 30s tg --url $remote.url --token $root_token build $id | complete
success $output
assert equal ($output.stdout | from json) "ok"

let sandbox = tg --url $remote.url --token $root_token sandbox create | referent node
let alice = tg --url $runner.url login --raw --name alice | from json
tg --url $runner.url --token $alice.token remote put default $remote.url
tg --url $runner.url --token $root_token grant $alice.user.id node $sandbox
let socket = $runner.url | str replace 'http+unix://' '' | url decode | path expand
let root_headers = { Authorization: $'Bearer ($root_token)', 'Content-Type': 'application/json' }
let reader_headers = { Authorization: $'Bearer ($alice.token)', 'Content-Type': 'application/json' }
let output = http post --full --allow-errors --max-time 10sec --unix-socket $socket --headers $reader_headers $'http://localhost/sandboxes/($sandbox)/destroy' '{"location":"remote"}'
assert equal $output.status 404 "sandbox read permission must not authorize destruction"
let output = http post --full --allow-errors --max-time 10sec --unix-socket $socket --headers $root_headers $'http://localhost/sandboxes/($sandbox)/destroy' '{"location":"local"}'
assert equal $output.status 404 "an explicit local location must not match a remote-owned sandbox"
tg --url $runner.url --token $root_token grant $alice.user.id parent $sandbox

let report = tg --url $remote.url --token $root_token checkpoint watch sandbox.control.destroy | from json | get watch
let output = http post --full --allow-errors --max-time 10sec --unix-socket $socket --headers $reader_headers $'http://localhost/sandboxes/($sandbox)/destroy' '{"location":"remote"}'
assert equal $output.status 200
tg --url $remote.url --token $root_token checkpoint wait --timeout 10s sandbox.control.destroy $report | ignore

# Repeated destruction remains local while the owner has not committed the destruction report.
let output = http post --full --allow-errors --max-time 10sec --unix-socket $socket --headers $reader_headers $'http://localhost/sandboxes/($sandbox)/destroy' '{"location":"remote"}'
assert equal $output.status 409
tg --url $remote.url --token $root_token checkpoint unwatch sandbox.control.destroy $report
assert equal (timeout 30s tg --url $remote.url --token $root_token sandbox wait $sandbox | from json) {}
