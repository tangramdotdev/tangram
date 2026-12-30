use ../../util/test.nu *

# The builtin clears the indicator and prints its completion message in the same terminal update.
const driver = path self ../../util/terminal_output.py

if (which python3 | is-empty) {
	skip_test "this test requires python3"
}

let directory = mktemp -d
let input = $directory | path join 'input'
let output = $directory | path join 'output.gz'
'contents' | save $input
let tangram = which tg | where type == external | get path | first
let result = ^python3 $driver $tangram builtin compress --format gz --input $input --output $output | complete
success $result $result.stdout
assert ($result.stdout =~ '\x1b\[\?2026h\x1b\[1F\x1b\[Jfinished compressing\r?\n\x1b\[\?2026l') $result.stdout
