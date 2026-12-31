use ../../util/test.nu *

# A read of a process's children reaches the process's holder when the holder starts the process during the read, although the index does not have the process.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	control: { read_timeout: 30 },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let connection = checkpoint watch runner.connection.accept --params { runner: $created.data.id } --token $root_token --url $remote.url
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}

let path = artifact {
	tangram.ts: '
		export default async () => {
			while (true) {
				await tg.sleep(1);
			}
		};
	',
}

let id = checkin push $remote $path --token $root_token

# Let the scheduler finish recovery and accept the runner before holding the index writes that recovery awaits.
checkpoint pass $connection | ignore
checkpoint unwatch $connection

# Hold the index writes, so that the index does not have the process, and hold the start of the process at its holder.
let write = checkpoint watch index.write --token $root_token --url $remote.url
let start = checkpoint watch process.control.index.started --token $root_token --url $remote.url
let parent = tg --url $remote.url --token $root_token spawn $id | referent node
checkpoint wait $start | ignore

# Read the children, and let the holder start the process once the read has sent its request.
let sent = checkpoint watch process.control.request.sent --params { kind: get_children, process: $parent } --token $root_token --url $remote.url
let url = $remote.url
let read = job spawn {
	let id = job id
	timeout 20s tg --url $url --token $root_token process children $parent | complete | job send --tag $id 0
}
checkpoint pass $sent | ignore
checkpoint unwatch $sent
checkpoint unwatch $start

# The holder answers the read.
let output = job recv --tag $read --timeout 30sec
success $output "the read should get the children from the holder"
assert equal ($output.stdout | from json) [] "the process should have no children"
checkpoint unwatch $write
