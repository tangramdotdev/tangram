use ../../util/test.nu *

# A process spawns a second child while the scheduler's queue is full and its first child waits for it, because the spawn returns instead of waiting for room in the queue, which the process's capacity would have to free.

if $nu.os-info.name != 'linux' { skip_test 'this test requires linux sandboxes' }

let local = server spawn --config {
	advanced: { checkpoints: true },
	runner: { sandbox_pool_size: 0, sandboxes: 1 },
	scheduler: { queue_capacity: 1 },
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			// Spawn a child that borrows the capacity of the parent until the parent closes its stdin.
			let first = await tg.spawn`read line`.stdin("pipe").sandbox();

			// Spawn a second child while the queue is full, then free the capacity of the parent.
			let second = await tg.spawn(leaf).sandbox();
			await first.stdin.close();
			await first.wait();
			let outcome = await second.wait();
			return outcome.output;
		}
		export let leaf = () => "leaf";
	',
}

# Hold the process before it runs, and fill the queue with a sandbox that waits for the capacity that the process holds.
let start = checkpoint watch runner.process.start
let root = tg build --detach --verbose $path | from json | get process
checkpoint wait $start 0 | ignore
tg sandbox create --no-tokens | ignore
checkpoint unwatch $start

let output = timeout 30s tg wait $root | complete
success $output 'the process should spawn its second child while the queue is full'
let outcome = $output.stdout | from json
assert equal $outcome.exit 0 'the process should successfully spawn both children'
assert equal $outcome.output "leaf"
