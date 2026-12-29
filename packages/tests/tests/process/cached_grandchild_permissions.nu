use ../../util/test.nu *

# Reusing a grandchild must not make permission checks grow faster than the number of children.

let local = server spawn --config { checkpoints: true }
let path = artifact {
	tangram.ts: '
		export const c = (file: tg.File, index: number) => file;
		const spawn = (file: tg.File, index: number) =>
			tg.spawn(c, file, index).sandbox().stdin("null").stdout("log").stderr("log");
		export const b = async (file: tg.File, index: number) => {
			const child = await spawn(file, index);
			await child.output();
			return child.id;
		};
		export default async (id: tg.File.Id, count: number) => {
			const file = tg.File.withId(id);
			for (let index = 0; index < count; index++) {
				const grandchild = await tg.build(b, file, index).cached(false);
				const reused = await spawn(file, index).cached(true);
				tg.assert(reused.id === grandchild);
				const output = await reused.output();
				tg.assert(output.id === id);
			}
			return true;
		};
	'
}
def measure [path: path, count: int] {
	let file = tg put ('tg.file("input ' + ($count | into string) + '")') | referent node
	let watch = checkpoint watch verification.cache.entry --count --params { resource: $file, shallow: true }
	let finish = checkpoint watch runner.process.finish
	let parent = tg build --detach $path -a $file -A ($count | into string) | referent node
	mut hit: any = null
	for _ in 0..<$count {
		let child = checkpoint pass $finish --after $hit
		let builder = checkpoint wait $finish --after $child.hit
		tg index
		checkpoint continue $finish $builder.hit
		$hit = $builder.hit
	}
	checkpoint unwatch $finish
	let result = tg wait $parent | from json
	assert equal $result.exit 0
	assert equal $result.output true
	let hits = checkpoint count $watch
	checkpoint unwatch $watch
	$hits
}
let small = measure $path 2
let large = measure $path 8
assert ($small > 0)
assert ($large <= 4 * $small) $'quadrupling cached grandchildren increased permission checks from ($small) to ($large)'
