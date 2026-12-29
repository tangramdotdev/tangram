use ../../util/test.nu *

# A process that reads each child's command should do linear work when the children use the same file.
let local = server spawn --config { checkpoints: true }
let path = artifact {
	tangram.ts: '
		export default async (id: tg.File.Id, count: number) => {
			const file = tg.File.withId(id);
			for (let i = 0; i < count; i++) {
				const child = await tg.spawn({
					args: ["-c", "exit 0", file],
					executable: "/bin/sh",
					host: tg.host.current,
				}).sandbox().cached(false);
				await child.command();
				tg.assert((await child.wait()).exit === 0);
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
let medium = measure $path 16
let large = measure $path 32
print $'The server examined ($small), ($medium), and ($large) entries for 8, 16, and 32 children.'
assert ($small > 0)
assert ($large <= 5 * $small) $'quadrupling the children increased the cache entries examined from ($small) to ($large)'
