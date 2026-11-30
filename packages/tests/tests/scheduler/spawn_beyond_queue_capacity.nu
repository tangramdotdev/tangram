use ../../util/test.nu *

# A process that spawns more children at once than the scheduler's queue holds succeeds, because the scheduler enqueues the children of a process when its queue is full.

if $nu.os-info.name != 'linux' { skip_test 'this test requires linux sandboxes' }

let local = server spawn --config {
	runner: { cpus: 1, overcommit: { cpu: 1 } },
	scheduler: { queue_capacity: 2, default_cpu: 1, default_memory: 1_073_741_824 },
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			let outputs = await Promise.all(
				Array.from({ length: 8 }, (_, index) => tg.build(child, index)),
			);
			return outputs.length;
		}
		export let child = (index: number) => index;
	',
}

let output = timeout 60s tg build $path | complete
success $output 'the process should spawn more children than the queue holds'
assert equal ($output.stdout | str trim) '8'
