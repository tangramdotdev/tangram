use ../../util/test.nu *

# A descendant in another session can write to an inherited pipe after wait returns.
if $nu.os-info.name != 'linux' or not ('/usr/bin/setsid' | path exists) {
	skip_test 'this test requires Linux and setsid'
}

let local = server spawn --config { checkpoints: true }
let directory = mktemp -d
^mkfifo ($directory | path join ready) ($directory | path join go)
let mounts = [/usr /lib /lib64 /bin] | where { path exists } | each {|path| [--mount $'($path | path expand):($path),ro'] } | flatten
let watch = tg checkpoint watch runner.process.exited | from json | get watch
let run = job spawn {
	let id = job id
	let script = r#'
		/usr/bin/setsid /bin/sh -c 'echo ready > /target/ready; read go < /target/go; printf after' </dev/null 2>/dev/null &
		read ready < /target/ready
		printf before
	'#
	let output = tg run --sandbox ...$mounts --mount $'($directory):/target,rw' --executable /bin/sh -- -ec $script | complete
	$output | job send --tag $id 0
}

# Wait for the process before letting its descendant finish writing.
let hit = tg checkpoint wait --timeout 30s runner.process.exited $watch | from json
tg checkpoint unwatch runner.process.exited $watch
assert equal (timeout 30s tg wait $hit.params.process | from json | get exit) 0
^timeout 30s sh -c 'echo go > "$1"' sh ($directory | path join go)
let output = job recv --tag $run --timeout 30sec
success $output
assert equal $output.stdout beforeafter
