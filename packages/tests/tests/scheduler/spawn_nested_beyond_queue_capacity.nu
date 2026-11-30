use ../../util/test.nu *

# A process whose children fill the scheduler's queue succeeds when a child that borrows its capacity builds a child of its own, because the scheduler enqueues the children of a process when its queue is full.

if $nu.os-info.name != 'linux' { skip_test 'this test requires linux sandboxes' }

let local = server spawn --config {
	runner: { sandbox_pool_size: 0, sandboxes: 1 },
	scheduler: { queue_capacity: 1 },
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			return await Promise.all([tg.build(child, 0), tg.build(child, 1)]);
		}
		export let child = (index: number) => tg.build(leaf, index);
		export let leaf = (index: number) => index;
	',
}

let output = timeout 30s tg build $path | complete
success $output 'the nested children should run while the queue is full'
assert equal ($output.stdout | from json) [0 1]
