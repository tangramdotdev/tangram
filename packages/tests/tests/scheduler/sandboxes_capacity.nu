use ../../util/test.nu *

# A runner has no more sandboxes started at once than its sandbox capacity, and a waiting parent lends its sandbox capacity to its children.

let local = server spawn --config {
	checkpoints: true,
	runner: { sandbox_pool_size: 0, capacity: { sandboxes: 1 } },
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			return Promise.all(["a", "b", "c"].map((name) => tg.build(child, name).sandbox()));
		}
		export let child = (name: string) => name;
	',
}

# Pause each process before it starts, and let the parent start.
let start = checkpoint watch runner.process.start
let unplaced = checkpoint watch scheduler.sandbox.unplaced
let root = tg build --detach --raw $path | from json | get process
let parent = checkpoint pass $start

# Pause the first child before it starts, while it borrows the parent's capacity.
let first = checkpoint wait $start --after $parent.hit

# The scheduler decides to keep the sandboxes of the other two children queued.
let hit = checkpoint pass $unplaced
mut after = $hit.hit
mut sandboxes = [$hit.params.sandbox]
while ($sandboxes | length) < 2 {
	let hit = checkpoint pass $unplaced --after $after
	$after = $hit.hit
	$sandboxes = $sandboxes | append $hit.params.sandbox | uniq
}
checkpoint unwatch $unplaced

# No other child has started while the first child holds the capacity.
assert equal (checkpoint count $start) 2 'only the parent and one child should have started'

# Each later child starts only after every earlier child has finished.
checkpoint continue $start $first.hit
let second = checkpoint wait $start --after $first.hit
assert equal (tg process status --timeout 0 $first.params.process | from json | get status) ["finished"] 'the second child should start after the first child finished'
checkpoint continue $start $second.hit
let third = checkpoint wait $start --after $second.hit
assert equal (tg process status --timeout 0 $second.params.process | from json | get status) ["finished"] 'the third child should start after the second child finished'
checkpoint unwatch $start

let output = timeout 30s tg wait $root | complete
success $output 'the children should run on the capacity that their parent lends'
assert equal ($output.stdout | from json | get output) ["a" "b" "c"]
