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
tg checkin --no-tokens $root | referent node

# Tag new versions of both dependencies.
let a2 = artifact { tangram.ts: 'export default function () { return "a2"; }' }
tg tag -p a/1.1.0 $a2
let b2 = artifact { tangram.ts: 'export default function () { return "b2"; }' }
tg tag -p b/1.1.0 $b2
tg index --database

let output = do --env { cd $root; tg update --table . a } | complete
success $output
snapshot ($output.stdout | str trim) '
	╭───────────┬─────────┬─────────┬─────────────╮
	│ CHANGE    │ FROM    │ TO      │ REQUIRED BY │
	├───────────┼─────────┼─────────┼─────────────┤
	│ ↑ updated │ a/1.0.0 │ a/1.1.0 │ tangram.ts  │
	╰───────────┴─────────┴─────────┴─────────────╯
'

let lock = open ($root | path join tangram.lock)
let relevant = $lock | lines | where {|l| $l =~ '[ab]/[0-9]+\.[0-9]+\.[0-9]+' } | each {|l| $l | str trim } | sort
snapshot $relevant '
	            "tag": "a/1.1.0"
	            "tag": "b/1.0.0"

'
