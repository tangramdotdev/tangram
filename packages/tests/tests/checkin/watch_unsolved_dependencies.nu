use ../../util/test.nu *

# Repeated watched checkins with --unsolved-dependencies preserve their watch and succeed cleanly, including after edits.

let local = server spawn

let dep = artifact { tangram.ts: 'export const x = 1;' }
tg tag -p dep/1.0.0 $dep

let path = artifact {
	tangram.ts: '
		import { x } from "dep/*";
		import { missing } from "./missing.tg.ts";
		export default () => [x, missing];
	'
}

let first = tg checkin --no-tokens --watch --unsolved-dependencies $path | referent node
let watches = tg watch ls $path | from json
assert equal ($watches | length) 1
let watch_id = $watches.0.id

# Repeat the identical checkin several times; the watch id and output stay identical.
for _ in 1..5 {
	let output = tg checkin --no-tokens --watch --unsolved-dependencies $path | complete
	success $output
	assert equal ($output.stdout | referent node) $first
	assert equal (tg watch ls $path | from json | get id) [$watch_id]
}

# Edit the file and repeat the checkin several times; the new contents are observed immediately and reused cleanly.
'
	import { x } from "dep/*";
	import { missing } from "./missing.tg.ts";
	export default () => [x, missing, "v2"];
' | save --force ($path | path join tangram.ts)

let cold = tg checkin --no-tokens --no-watch --unsolved-dependencies $path | referent node
assert ($cold != $first)
for _ in 1..5 {
	let output = tg checkin --no-tokens --watch --unsolved-dependencies $path | complete
	success $output
	assert equal ($output.stdout | referent node) $cold
	assert equal (tg watch ls $path | from json | get id) [$watch_id]
}
