use ../../util/test.nu *

# Spawning and finishing with a command authorized by the current index do not need to await indexing.

let directory = mktemp -d
let root_token = random chars
let config = {
	authentication: {
		root: { token: $root_token },
		users: { providers: { insecure: true } },
	},
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	scheduler: { durable: true },
}
let local = server spawn --directory $directory --config $config
let alice = tg --url $local.url login --raw --name alice | from json
let path = artifact {
	tangram.ts: '
		export function run() {
			return "hello";
		}

		export default function () {
			return tg.command(run);
		}
	',
}
let id = checkin push $local $path --token $alice.token
let build = tg --url $local.url --token $alice.token build --detach --raw $id | from json
let command = tg --url $local.url --token $alice.token wait $build.process | from json | get output.value
tg --url $local.url --token $alice.token grant $alice.user.id object_subtree $command | ignore
tg --url $local.url --token $alice.token index --database
let config = (
	$local.config
	| upsert checkpoints true
	| upsert indexer.archive_queue.durable false
	| upsert indexer.index_queue.default.durable false
	| upsert indexer.index_queue.priority.durable false
	| upsert scheduler.durable false
)

# Restart, and once the waits for indexing at startup are done, hold every request to await indexing, so that a run that awaits indexing does not finish.
let pid = server_pid $local.directory
kill --signal 2 $pid
wait_for_exit $pid
let local = server spawn --directory $directory --config $config
tg --url $local.url --token $root_token sandbox create --wait | ignore
tg --url $local.url --token $root_token index
let receive = tg --url $local.url --token $root_token checkpoint watch indexer.request.receive | from json | get watch

let output = (
	tg --url $local.url --token $alice.token run --cached=false --detach --local --stderr null --stdout null --raw $command
	| complete
)
success $output "a current subtree authorization should avoid awaiting indexing."
let process = $output.stdout | from json | get process
let output = tg --url $local.url --token $root_token wait $process | complete
success $output "finishing with a current subtree authorization should avoid awaiting indexing."
tg --url $local.url --token $root_token checkpoint unwatch indexer.request.receive $receive
