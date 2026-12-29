use ../../util/test.nu *

# A process that reads each child's output should do linear work when the children return the same file.
let local = server spawn --config { checkpoints: true }
let path = artifact {
	tangram.ts: '
		export const child = (file: tg.File, index: number) => file;
		export default async (id: tg.File.Id, count: number) => {
			const file = tg.File.withId(id);
			for (let i = 0; i < count; i++) {
				const output = await tg.build(child, file, i).cached(false);
				tg.assert(output.id === id);
			}
			return true;
		};
	',
}

# Pass the ID as a string to keep the file out of the parent's command objects.
def measure [path: path, count: int] {
	let file = tg put ('tg.file("input ' + ($count | into string) + '")') | referent node
	let watch = checkpoint watch verification.cache.entry --count --params { resource: $file, shallow: true }
	assert equal (tg build $path -a $file -A ($count | into string) | from json) true
	let hits = checkpoint count $watch
	checkpoint unwatch $watch
	$hits
}

let small = measure $path 8
let large = measure $path 32
assert ($small > 0)
assert ($large <= 5 * $small) $'quadrupling the children increased the cache entries examined from ($small) to ($large)'
