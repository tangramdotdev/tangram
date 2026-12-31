use ../../util/test.nu *

let _ = server spawn
let path = artifact {
	tangram.ts: 'export default (...args: Array<tg.Value>) => args;'
}

let output = tg run -a first --arg-value '42' '--arg-string=-x' -a --help $path -A after | complete
success $output
assert equal ($output.stdout | from json) [first 42 '-x' '--help' '-A' after]

let output = tg build '--arg-value=true' --arg-string 'true' -A '42' $path --bootstrap --help | complete
success $output
assert equal ($output.stdout | from json) [true 'true' 42 '--bootstrap' '--help']

let process = tg spawn $path --help -A true | referent node
let output = tg output --json $process | from json
assert equal $output ['--help' '-A' 'true']

let output = tg run $path first -- -A after | complete
success $output
assert equal ($output.stdout | from json) [first '--' '-A' after]

let output = tg run $path --help --bootstrap -A true | from json
assert equal $output ['--help' '--bootstrap' '-A' 'true']

let output = tg run $path -- --help | from json
assert equal $output ['--help']
