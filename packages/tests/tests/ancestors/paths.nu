use ../../util/test.nu *

# A file appears in two directories under one root. Each branch should reach the same process.
let local = server spawn
let path = artifact {
	tangram.ts: '
		export default () => tg.directory({
			left: { a: tg.file("shared") },
			right: { b: tg.file("shared") },
		});
	'
}
let process = tg build --detach $path | referent node
let root = (tg wait $process | from json).output.value | referent node
tg index
let directories = tg object children $root | from json | sort
let file = tg object children $directories.0 | from json | first | referent node

# Stop independently on each branch, and resume after the first complete path.
let first = [$process $root $directories.0]
let second = [$process $root $directories.1]
let page = tg ancestors $file --until process --limit 1 --raw | from json
assert equal $page.paths [$first]
assert equal $page.next $first
let remaining = tg ancestors $file --until process --after ($page.next | str join ',') --json | from json
assert equal $remaining [$second]
let paths = tg ancestors $file --until process --limit 1 --all --json | from json
assert equal $paths [$first $second]
let done = tg ancestors $file --until process --after ($second | str join ',') --json | from json
assert equal $done []

# A nearer directory stops the search before it reaches the root directory.
let paths = tg ancestors $file --until directory --json | from json
assert equal $paths [[$directories.0] [$directories.1]]

# The resume path must follow real edges and stop at the first matching node.
failure (tg ancestors $file --after $root | complete)
failure (tg ancestors $file --until directory --after ([$root $directories.0] | str join ',') | complete)
