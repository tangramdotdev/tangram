use ../util/test.nu *

# A sandbox can be created with hostname, mount, and network options, listed with those options reflected, and destroyed so that it is eventually cleaned and no longer found.

let local = server spawn --config { indexer: { cleaning: {} }, sandbox: { ttl: 0 } }

let create = if $nu.os-info.name == 'linux' {
	tg sandbox create --no-tokens --hostname sandbox-test --mount /tmp:/sandbox,ro --no-network | referent node
} else {
	tg sandbox create --no-tokens --mount /tmp:/sandbox,ro --no-network | referent node
}
let create = $create | str trim
assert ($create | str starts-with "sbx_")

let list = tg sandbox list | from json
let referent = ($list | where node == $create | first)
assert (($referent | get --optional options.tokens.local) != null) "sandbox list should return a token"
let list = tg sandbox list --expand | from json
let sandbox = ($list | where data.id == $create | first)
if $nu.os-info.name == 'linux' {
	assert ($sandbox.data.hostname == "sandbox-test")
}
assert (($sandbox.data.mounts | first) == $"('/tmp' | path expand):/sandbox,ro")
assert (($sandbox.data.network? | is-empty))
assert (($sandbox | get --optional tokens.local) != null) "sandbox list should return a token"

tg sandbox destroy $create
tg wait $create
tg index

let list = tg sandbox list | from json
assert ($list | where node == $create | is-empty) "the destroyed sandbox should leave the list"

tg clean
let output = tg sandbox get $create | complete
failure $output "the sandbox should be cleaned"
snapshot --normalize $output.stderr '
	error an error occurred
	-> failed to find the sandbox
	   sandbox = sbx_0000000000000000000000000000

'
