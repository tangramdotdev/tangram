use ../../util/test.nu *

# The metadata and the availability of a process that this server's runner started before the server accepted its start, and a touch of it, wait for the start and then for the index.

let local = server spawn --config { checkpoints: true, control: { read_timeout: 30 } }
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

# Let the parent start, and hold the start of the child, which its parent spawns on this server's runner, and the index writes, so that the index does not have the child.
let start = checkpoint watch runner.process.control.connect
let parent = tg spawn --network $path | referent node
let hit = checkpoint wait $start
let write = checkpoint watch index.write
checkpoint continue $start $hit.hit
let child = checkpoint wait $start --after $hit.hit | get params.process

# Read and touch the child, and wait for each request to wait for the start.
let operations = [metadata availability touch]
let jobs = $operations | each { |operation|
	let wait = checkpoint watch process.start.wait --params { process: $child }
	let job = job spawn {
		let id = job id
		timeout 50s tg process $operation $child | complete | job send --tag $id 0
	}
	checkpoint pass $wait | ignore
	checkpoint unwatch $wait
	$job
}

# Send the start, and let the index have the child, after which each request succeeds.
checkpoint unwatch $start
checkpoint unwatch $write
for entry in ($operations | zip $jobs) {
	success (job recv --tag $entry.1 --timeout 50sec) $'the ($entry.0) should find the child'
}

# Stop the child, after which its parent finishes.
tg signal --signal TERM $child
tg wait $parent | ignore
