use ../../util/test.nu *

let local = server spawn
let path = artifact {
	tangram.ts: 'export default function () { return "hello"; }'
}
let process = tg build --no-tokens --detach $path | referent node
tg wait $process | ignore

# Check the status stream in both formats.
assert equal (tg process status $process | from json) [finished]
assert equal (tg process status $process --json --pretty | from json) [finished]
let table = tg process status $process --table
snapshot $table '
	╭────────────╮
	│ STATUS     │
	├────────────┤
	│ finished   │
	╰────────────╯
'

# Check the vertical and horizontal process layouts.
let data = tg process get $process | from json
assert equal $data.status finished
let record = tg process get --table $process
assert ($record | str contains "│ Command")
assert ($record | str contains "finished")
let rows = tg process list --expand --any-status --print=table
assert ($rows | str contains "│ STATUS")
assert ($rows | str contains "finished")
assert equal (tg build --print=string $path) hello
assert equal (tg build --print=tgon $path) '"hello"'
assert equal (tg build --json $path | from json) hello

# Print the process output as a Tangram value.
assert equal (tg process output $process) '"hello"'
assert equal (tg process output --print=string $process) hello
assert equal (tg process output --print=tgon $process) '"hello"'
assert equal (tg output --json $process | from json) hello
failure (tg output --table $process | complete)

# Preserve object tokens unless the caller opts out.
let file = artifact { tangram.ts: 'export default function () { return tg.file("hello"); }' }
let build = tg build --detach $file
let output = tg output --json $build | from json | get value
assert not ($output | referent tokens local | is-empty)
let id = $output | referent node
assert equal (tg output --json --no-tokens $build | from json | get value) $id
assert equal (tg output --no-tokens $build) $id

# Null results stay silent by default and are valid JSON when requested.
let empty = artifact { tangram.ts: 'export default function () { return null; }' }
assert equal (tg build $empty | complete).stdout ""
assert equal (tg build --json $empty) "null"
