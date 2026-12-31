use ../../util/test.nu *

# The metadata and the availability of a process that has started, and a touch of it, wait for the index to have the process, and do not reveal the process to a user without permission.

let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	checkpoints: true,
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
let mallory = tg --url $remote.url login --raw --name mallory | from json

let path = artifact {
	tangram.ts: '
		export default async () => {
			const child = await tg.spawn({
				args: ["-c", "trap \"exit 0\" TERM; while :; do sleep 0.1; done"],
				executable: "sh",
				network: true,
			}).sandbox(false);
			await child.wait();
		};
	',
}
let id = checkin push $remote $path --token $root_token
tg --url $remote.url --token $root_token index --database

# Let the scheduler finish recovery and accept the runner before holding the index writes that recovery awaits.
checkpoint pass $connection | ignore
checkpoint unwatch $connection

# Hold the index writes, so that the index does not have the child, which the parent's holder names.
let write = checkpoint watch index.write --token $root_token --url $remote.url
let parent = tg --url $remote.url --token $root_token spawn --network $id | referent node
let children = ^timeout 30s tg --url $remote.url --token $root_token process children --no-timeout --length 1 $parent | from json
let child = $children | first | get id

# Read and touch the child, and wait for its holder to answer each request.
let url = $remote.url
let operations = [metadata availability touch]
let jobs = $operations | each { |operation|
	let published = checkpoint watch process.control.response.published --params { kind: get, process: $child } --token $root_token --url $url
	let job = job spawn {
		let id = job id
		timeout 50s tg --url $url --token $root_token process $operation $child | complete | job send --tag $id 0
	}
	checkpoint pass $published | ignore
	checkpoint unwatch $published
	$job
}

# Let the index have the child, after which each request succeeds.
checkpoint unwatch $write
for entry in ($operations | zip $jobs) {
	success (job recv --tag $entry.1 --timeout 50sec) $'the ($entry.0) should find the child'
}

# A user without permission gets the same error for the child as for a process that does not exist.
let missing = 'pcs_010000000000000000000000000000000000000000000000000000'
for operation in $operations {
	let output = tg --url $url --token $mallory.token process $operation $child | complete
	failure $output $'the ($operation) should not find the child without permission'
	let expected = tg --url $url --token $mallory.token process $operation $missing | complete
	failure $expected
	assert equal ($output.stderr | str replace --all $child $missing) $expected.stderr
}

# Stop the child, after which its parent finishes.
tg --url $url --token $root_token signal --signal TERM $child
tg --url $url --token $root_token wait $parent | ignore
