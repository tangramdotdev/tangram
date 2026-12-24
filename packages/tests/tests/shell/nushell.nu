use ../../util/test.nu *

# Exercise both command names and remove a hidden environment by reference.
let local = server spawn
$env.XDG_STATE_HOME = $env.TMPDIR
let path = artifact {
	tangram.ts: '
		export const home = () => tg.file("#!/bin/sh\nexec env \"$@\" STACK=$STACK/home", { executable: true });
		export const project = () => tg.file("#!/bin/sh\nexec env \"$@\" STACK=$STACK/project", { executable: true });
		export const env = () => tg.file("#!/bin/sh\nexec env \"$@\" STACK=$STACK/tools", { executable: true });
	'
}
cd $path
tg shell integration nu | save integration.nu
let output = ^$nu.current-exe --no-config-file -c '
	use std/assert
	source integration.nu
	$env.STACK = "host"
	tg env activate --protect ".#home"
	tangram environment activate --no-inherit ".#project"
	tg env activate
	print $env.STACK
	tg env reload
	let entries = tg env list --json | from json
	assert equal (tg env | from json) $entries
	assert equal (tg environment --columns inherit --json | from json | get inherit) [true false true]
	let rows = tg env --columns protected,reference --table | lines | where {str starts-with "│"} | skip 1
	assert equal ($rows | each {split row "│" | get 1 | str trim | into bool}) ($entries | get protected)
	assert equal ($rows | each {split row "│" | get 2 | str trim}) ($entries | get reference)
	print ($entries | get protected | to nuon)
	tangram env deactivate ".#project"
	print $env.STACK
	tg env deactivate --force ".#home"
	print $env.STACK
	tg environment deactivate
	print $env.STACK
' | complete
success $output
snapshot $output.stdout '
	host/project/tools
	[true, false, false]
	host/home/tools
	host/tools
	host

'
