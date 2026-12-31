use ../../util/test.nu *

const driver = path self ../../util/terminal_output.py

if (which python3 | is-empty) {
	skip_test "this test requires python3"
}

let local = server spawn
let id = tg put 'tg.file("hello")' | referent node
tg index
let tangram = which tg | where type == external | get path | first
hide-env --ignore-errors NO_COLOR

# Preserve the JSON and indent it on a terminal, even when colors are disabled.
for args in [[metadata --json] [metadata --raw] [object get --raw]] {
	let piped = ^$tangram ...$args $id
	assert equal ($piped | lines | length) 1
	let output = ^python3 $driver $tangram ...$args $id | complete
	success $output $output.stdout
	let plain = $output.stdout | str replace --all --regex '\x1b\[[0-9;]*m' ''
	assert not equal $plain $output.stdout
	assert ($plain =~ '\r?\n  "')
	assert equal ($plain | from json) ($piped | from json)
	let uncolored = with-env {NO_COLOR: '1'} { ^python3 $driver $tangram ...$args $id | complete }
	success $uncolored $uncolored.stdout
	assert equal $uncolored.stdout $plain
}

# Select the style independently of color for trees, TGON, and JSON.
with-env { NO_COLOR: '1' } {
	for args in [[tree] [get] [metadata --json]] {
		let plain = ^$tangram ...$args $id
		let pretty = ^$tangram ...$args --pretty $id
		assert equal $plain (^$tangram ...$args --plain $id)
		let output = ^python3 $driver $tangram ...$args $id
		assert equal ($output | lines) ($pretty | lines)
		let output = ^python3 $driver $tangram ...$args --plain $id
		assert equal ($output | lines) ($plain | lines)
	}
}
