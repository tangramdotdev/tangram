use ../../util/test.nu *

let local = server spawn
let path = artifact {
	tangram.ts: 'export default () => { console.log("out"); console.error("err"); }'
}

# A viewer requires a sandbox, and disabling it leaves the run unsandboxed.
for view in [inline fullscreen] {
	let output = tg --no-quiet run --view $view $path | complete
	failure $output
	assert ($output.stderr | str contains "--sandbox")
}
let output = tg run --view none $path | complete
success $output
assert equal $output.stdout "out\n"
assert equal $output.stderr "err\n"

# A viewer logs both streams by default and respects explicit stdio options.
for flags in [[] [--stdout 'null']] {
	let output = tg --verbose run --sandbox --view inline ...$flags $path | complete
	success $output
	let process = $output.stderr | parse --regex '(pcs_[0-9a-z]+)' | get 0.capture0
	let log = tg log $process | complete
	success $log
	assert equal $log.stdout (if ($flags | is-empty) { "out\n" } else { "" })
	assert equal $log.stderr "err\n"
}
