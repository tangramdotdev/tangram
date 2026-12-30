use ../../util/test.nu *

# Without a stopping kind the walk can continue beyond the producing process.
let local = server spawn
let path = artifact {
	tangram.ts: '
		export const child = () => tg.file("hello");
		export default async function () {
			await tg.build(child);
		}
	'
}
let parent = tg build --detach $path | referent node
tg wait $parent | ignore
tg index
let child = tg process children $parent | from json | first | get id
let file = tg process output $child --json | from json | get value | referent node
let paths = tg ancestors $file --json | from json
assert ($paths | any { $in == [$parent $child] })
assert equal (tg ancestors $file --until process --json | from json) [[$child]]
assert equal (tg ancestors $child --until process --json | from json) [[$parent]]

# In ancestor mode, a process expands to its own parents.
let tree = tg tree --ancestors --depth 2 $file | ansi strip
assert ($tree | str contains $child)
assert ($tree | str contains $parent)
