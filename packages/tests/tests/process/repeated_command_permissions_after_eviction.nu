use ../../util/test.nu *

# A process that reads its children's commands after the server evicts the children's permissions should do linear work when the children use the same file.
let local = server spawn --config { checkpoints: true }
let path = artifact {
	tangram.ts: '
		export const gate = () => true;
		const spawn = async (file: tg.File) => {
			const child = await tg.spawn({
				args: ["-c", "exit 0", file],
				executable: "/bin/sh",
				host: tg.host.current,
			}).sandbox().cached(false);
			tg.assert((await child.wait()).exit === 0);
			return child;
		};
		export default async (id: tg.File.Id, count: number) => {
			const file = tg.File.withId(id);
			const children = [];
			for (let i = 0; i < count; i++) {
				children.push(await spawn(file));
			}
			await tg.build(gate).cached(false);
			for (const child of children) {
				await child.command();
			}
			for (let i = 0; i < count; i++) {
				await spawn(file);
			}
			return true;
		};
	',
}

# Pass the ID as a string to keep the file out of the parent's command objects.
def measure [path: path, count: int] {
	let file = tg put ('tg.file("input ' + ($count | into string) + '")') | referent node
	let start = checkpoint watch runner.process.start
	let evicted = checkpoint watch permission.evict.finished
	let build = job spawn {
		let id = job id
		timeout 50s tg build $path -a $file -A ($count | into string) | complete | job send --tag $id 0
	}

	# Release the parent and its children, and hold the gate.
	let parent = checkpoint pass $start
	mut hit = $parent.hit
	mut children = []
	for _ in 0..<$count {
		let child = checkpoint pass $start --after $hit
		$hit = $child.hit
		$children = $children | append $child.params.process
	}
	checkpoint wait $start --after $hit | ignore

	# Wait for the server to evict the permissions of every child.
	mut hit: any = null
	while ($children | is-not-empty) {
		let eviction = checkpoint pass $evicted --after $hit
		$hit = $eviction.hit
		$children = $children | where $it != $eviction.params.principal
	}
	checkpoint unwatch $evicted

	# Count the entries that the server examines after the gate.
	let watch = checkpoint watch verification.cache.entry --count --params { resource: $file, shallow: true }
	checkpoint unwatch $start
	let output = job recv --tag $build --timeout 55sec
	success $output
	assert equal ($output.stdout | from json) true
	let hits = checkpoint count $watch
	checkpoint unwatch $watch
	$hits
}

let small = measure $path 4
let large = measure $path 16
assert ($small > 0)
assert ($large <= 5 * $small) $'quadrupling the children increased the cache entries examined from ($small) to ($large)'
