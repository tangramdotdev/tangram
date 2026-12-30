use ../../util/test.nu *

let local = server spawn
let path = artifact { tangram.ts: 'export default () => "hello";' }
for view in [inline fullscreen] {
	let build = tg --quiet build --view $view $path | complete
	failure $build
	assert ($build.stderr | str contains "cannot use --quiet with --view") $build.stderr
	let run = with-env {TANGRAM_QUIET: 'true'} { tg run --sandbox --view $view $path | complete }
	failure $run
	assert ($run.stderr | str contains "cannot use --quiet with --view") $run.stderr
}
let output = tg --quiet build $path | complete
success $output
assert equal $output.stderr ""
assert equal (tg --quiet build --view none $path) ($output.stdout | str trim)
let output = with-env {TANGRAM_QUIET: 'true'} { tg --no-quiet build --view inline $path | complete }
success $output
assert not ($output.stderr | str contains "info ") $output.stderr
let conflict = tg -q build -v $path | complete
failure $conflict
assert ($conflict.stderr | str contains "cannot use --quiet with --verbose") $conflict.stderr

let verbose = with-env {TANGRAM_VERBOSE: 'true'} { tg build --no-quiet --view none $path | complete }
success $verbose
assert ($verbose.stderr | str contains "pcs_") $verbose.stderr
for flag in [--no-verbose --verbose=false] {
	let normal = with-env {TANGRAM_VERBOSE: 'true'} { tg --no-quiet build $flag --view none $path | complete }
	success $normal
	assert equal $normal.stderr ""
	assert equal $normal.stdout $verbose.stdout
}
let inherited = with-env {TANGRAM_QUIET: 'true', TANGRAM_VERBOSE: 'true'} { tg build $path | complete }
success $inherited
assert equal $inherited.stderr ""
let quiet = with-env {TANGRAM_QUIET: 'false', TANGRAM_VERBOSE: 'true'} { tg build -q $path | complete }
success $quiet
assert equal $quiet.stderr ""

# Checkin diagnostics survive both quiet mode and redirection.
for flag in [--quiet --no-quiet] {
	let source = artifact { tangram.ts: 'export default (path: string) => import(path);' }
	let result = tg $flag checkin $source | complete
	success $result
	assert ($result.stderr | str contains "error The argument to the import function must be a string literal.") $result.stderr
	assert not ($result.stderr | str contains "\u{1b}")
}
