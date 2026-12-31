use ../../util/test.nu *

# A sibling's cache-hit query and module loads must stay correct while every command sync is delayed.

let root_token = random chars

# Spawn the remote. It holds no runner role, so the build can only complete by way of the runner.
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}

# Create the runner and its token.
let created = tg --url $remote.url --token $root_token runner create | from json

# Spawn the runner with checkpoints enabled.
let runner = server spawn --name runner --config {
	checkpoints: true,
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: 'default', token: $created.token.string },
}

# Create user credentials and spawn the local server.
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# Watch the command synces so they can be held, and watch the finished processes.
let push_watch = (
	tg --url $runner.url checkpoint watch runner.process.command.sync.started
	| from json
	| get watch
)
let finished_watch = tg --url $runner.url checkpoint watch runner.process.finished | from json | get watch

# tangram.ts and dep.tg.ts import each other. foo and bar both build dep, so one of them receives
# it as a cache hit while dep's command sync is still held.
let path = artifact {
	tangram.ts: '
		import dep from "./dep.tg.ts";
		import file from "./file.txt";

		export default () => {
			return tg.directory({
				foo: tg.build(foo),
				bar: tg.build(bar),
			})
		}

		export const foo = () => {
			return tg.build(dep);
		};

		export const bar = () => {
			return tg.build(dep);
		};
	',
	dep.tg.ts: '
		import * as root from "./tangram.ts";
		import file from "./file.txt";
		export default () => {
			return file;
		};
	',
	file.txt: 'hello, world asdfad',
}
let build = job spawn {
	let job_id = job id
	let output = tg --url $local.url build --remote $path | complete
	$output | job send --tag $job_id 0
}

# Hold every command sync until dep, foo, and bar have finished, then release them all by unwatching.
let output = tg --url $runner.url checkpoint wait --timeout 30s runner.process.command.sync.started $push_watch | complete
success $output "the runner must push a child command on the shortcut path"
for index in 0..2 {
	let output = tg --url $runner.url checkpoint wait --timeout 30s runner.process.finished $finished_watch | complete
	success $output "dep, foo, and bar must finish while the command synces are held"
	tg --url $runner.url checkpoint continue runner.process.finished $finished_watch $index
}
tg --url $runner.url checkpoint unwatch runner.process.finished $finished_watch
tg --url $runner.url checkpoint unwatch runner.process.command.sync.started $push_watch

# The build must complete and the user must read the output.
let result = try { job recv --tag $build --timeout 60sec } catch { null }
if $result == null {
	error make { msg: "the build did not complete after the command synces were released" }
}
success $result "the build must succeed with delayed command synces"

let directory = $result.stdout | str trim
let read = tg --url $local.url get $directory --depth inf | complete
success $read "the user must read the pushed output"
