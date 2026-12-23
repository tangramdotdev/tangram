use ../../util/test.nu *

# Updating with a pattern argument bumps only the named dependency.

let local = server spawn

let a1 = artifact { tangram.ts: 'export default function () { return "a1"; }' }
tg tag -p a/1.0.0 $a1
let b1 = artifact { tangram.ts: 'export default function () { return "b1"; }' }
tg tag -p b/1.0.0 $b1

let root = artifact {
	tangram.ts: '
		import a from "a/^1";
		import b from "b/^1";
	'
}
tg checkin $root | referent node

# Tag new versions of both dependencies.
let a2 = artifact { tangram.ts: 'export default function () { return "a2"; }' }
tg tag -p a/1.1.0 $a2
let b2 = artifact { tangram.ts: 'export default function () { return "b2"; }' }
tg tag -p b/1.1.0 $b2
tg index --database

let output = do --env { cd $root; tg update --table . a } | complete
success $output
snapshot ($output.stdout | str trim) '
	╭───────────┬─────────┬─────────────┬─────────╮
	│ CHANGE    │ FROM    │ REQUIRED BY │ TO      │
	├───────────┼─────────┼─────────────┼─────────┤
	│ ↑ updated │ a/1.0.0 │ tangram.ts  │ a/1.1.0 │
	╰───────────┴─────────┴─────────────┴─────────╯
'

let lock = open --raw ($root | path join tangram.lock) | from json
let dependencies = $lock.nodes | where kind == file | first | get dependencies
assert equal ($dependencies."a/^1" | referent option tag) "a/1.1.0"
assert equal ($dependencies."b/^1" | referent option tag) "b/1.0.0"
