use ../../util/test.nu *

let local = server spawn
let path = artifact {
	tangram.ts: 'export default function () { return "hello"; }'
}
let process = tg build --detach $path
assert equal $process ($process | referent node)
tg wait $process | ignore

# Check the status stream in both formats.
assert equal (tg process status $process | from json) [{status: finished}]
assert equal (tg process status $process --json --pretty | from json) [{status: finished}]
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
failure (tg get --bytes $process | complete)
assert equal (tg pcs get $process --fields owner,status,retry,creator --json | from json) {status: finished}
failure (tg pcs get $process --raw --fields retry,owner | complete)
assert equal (tg pcs ls --any-status --columns status,owner,retry --json | from json | first) {status: finished}

# Tables use typed defaults even when Serde skips the corresponding fields.
let defaults = tg pcs get $process --fields retry,owner,creator --table | lines | where {str starts-with "│"}
assert equal ($defaults | each {split row "│" | get 1 | str trim}) [Retry Owner Creator]
assert equal ($defaults | each {split row "│" | get 2 | str trim}) ["false" root root]
let rows = tg pcs ls --any-status --columns retry,owner,id --table | lines
assert equal ($rows | get 3 | split row "│" | str trim | compact --empty) ["false" root $process]
assert equal (tg process status $process --raw | from json) finished
failure (tg process status $process --raw --columns status | complete)

let record = tg process get --table $process
assert equal $record (tg get --table $process)
assert ($record | str contains "│ Command")
assert ($record | str contains "finished")
let selected = tg process get $process --fields status,id,created_at --json | from json
assert equal ($selected | columns) [status id created_at]
assert equal $selected.id $process
assert equal $selected.created_at $data.created_at
assert equal (tg get $process --fields status,id,created_at --json | from json) $selected
assert equal (tg get $process --fields status,id --table) (tg process get $process --fields status,id --table)
failure (tg get $process --fields hostname | complete)
let full = tg process get $process --raw | from json
assert equal $full.data $data
assert equal $full.data.id $process
assert equal $full.id? null
assert equal (tg get $process --raw | from json) {kind: process, value: $full}
failure (tg get $process --raw --fields id | complete)
assert ($record | str contains "│ Created at")
assert ($record | str contains "│ Finished at")
let labels = $record | lines | where {str starts-with "│"} | each {split row "│" | get 1 | str trim} | compact --empty
assert equal ($labels | first) ID
assert equal ($labels | skip) ($labels | skip | sort)
let availability = tg availability $process --columns scope,available --json | from json
assert equal ($availability | columns) [scope available]
assert equal ($availability | get scope) [Node Subtree]
let ids = tg ps --any-status --json | from json
assert equal $ids [{id: $process}]
assert equal (tg ps --any-status --columns id --json | from json) $ids
let page = tg ps --any-status --raw | from json
assert equal $page.items.0.data.id $process
assert equal $page.items.0.id? null
assert equal $page.items.0.data.status finished
assert equal (tg ps --any-status --columns location,status --json | from json) [{location: local, status: finished}]
let selected = tg process list --columns status,id,created_at --any-status --json | from json
assert equal (tg pcs ls --columns status,id,created_at --any-status --json | from json) $selected
assert equal ($selected | columns) [status id created_at]
assert equal ($selected | where id == $process | first | get status) finished
failure (tg process list --raw --columns id | complete)
let header = tg pcs ls --any-status --columns created_at,id --table | lines | get 1
assert equal ($header | split row "│" | str trim | compact --empty) ["CREATED AT" ID]
let rows = tg process metadata $process --all-columns --table | lines
assert equal ($rows.1 | split row "│" | str trim) ["" "" COUNT DEPTH SIZE SOLVABLE SOLVED ""]
assert equal ($rows.3 | split row "│" | get 1 | str trim) "Process Subtree"
assert equal ($rows.4 | split row "│" | get 1 | str trim) "Command Node"
assert equal ($rows.5 | split row "│" | get 1 | str trim) "Command Subtree"
let all = tg process metadata $process --all-columns --json | from json
assert equal $all.0.scope "Process Subtree"
let metadata = tg process metadata $process --columns depth,count --json | from json
assert equal ($metadata | columns) [scope depth count]
assert equal $metadata.1.scope "Command Node"
failure (tg process metadata $process --columns objects | complete)
assert equal (tg process status $process --columns status --json | from json) [{status: finished}]
let rows = tg process list --all-columns --any-status --print=table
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

# Object output uses the same ID in text and JSON.
let file = artifact { tangram.ts: 'export default function () { return tg.file("hello"); }' }
let build = tg build --detach $file
let output = tg output --json $build | from json | get value
let id = $output | referent node
assert equal (tg output --json $build | from json | get value | referent node) $id
assert equal (tg output $build) $id
assert equal (tg output --print=tgon -D inf --blobs $build) 'tg.file("hello")'
failure (tg output --json -D 1 $build | complete)
failure (tg output --print=string --blobs $build | complete)

# Null results stay silent by default and are valid JSON when requested.
let empty = artifact { tangram.ts: 'export default function () { return null; }' }
assert equal (tg build $empty | complete).stdout ""
assert equal (tg build --json $empty) "null"

# Only detached commands return the spawn response.
for result in [
	(tg run --raw --executable /bin/sh -- -c "echo noisy" | complete)
	(tg run --raw --sandbox $path | complete)
	(tg build --raw $path | complete)
] {
	failure $result
	assert equal $result.stdout ""
	assert ($result.stderr | str contains "--raw requires --detach")
}
for response in [
	(tg spawn --raw $path | from json)
	(tg run -d --sandbox --raw $path | from json)
	(tg build -d --raw $path | from json)
] {
	assert ($response.process | str starts-with "pcs_")
	assert equal (tg wait --raw $response.process | from json | get output) hello
}

# A detached process prints its ID even when the reference has a path and a location.
for id in [
	(tg build -d --local --print=string $path)
	(tg run -d --sandbox $path)
	(tg process spawn $path)
	(tg build -d --json $path | from json)
	(tg run -d --sandbox --json $path | from json)
	(tg spawn --json $path | from json)
] {
	assert ($id | str starts-with 'pcs_')
	assert equal $id ($id | referent node)
	assert equal (tg wait $id | from json | get exit) 0
}

let selected = tg spawn --fields process,location --json $path | from json
assert equal ($selected | columns) [process location]
assert equal $selected.location local
assert equal $selected.process ($selected.process | referent node)
failure (tg spawn --fields process --raw $path | complete)
