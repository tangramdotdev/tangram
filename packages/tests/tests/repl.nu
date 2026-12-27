use ../util/test.nu *

# The V8 REPL evaluates an expression and exits cleanly with or without a previous evaluation.
const driver = path self ../util/terminal_output.py

if (which python3 | is-empty) {
	skip_test "this test requires python3"
}

let local = server spawn
let tangram = which tg | where type == external | get path | first
let output = ^python3 $driver --line '.exit' $tangram repl --engine v8 | complete
success $output $output.stdout

let output = ^python3 $driver --line '6 * 7' --line '.exit' $tangram repl --engine v8 | complete
success $output $output.stdout
let output = $output.stdout | str replace --all --regex '\x1b\[[0-9;]*m' ''
assert ($output =~ '\r\n42\r\n')
