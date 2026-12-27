use ../../util/test.nu *

# A capture that reaches the maximum number of nodes completes with the permissions that it found.

let root_token = random chars
let local = server spawn --now '2026-01-01T00:00:00Z' --config {
	verification: { permissions: { searches: { unnamed: true } } },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	indexer: { capture: { delegation_ttl: 60, max_nodes: 2 } }
	object: { permission_ttl: 60 }
	scheduler: { runner_ttl: 300 }
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json

# Create a directory with two files whose dependency is missing, so that the capture must verify each file.
let missing = 'fil_010000000000000000000000000000000000000000000000000000'
let expression = 'tg.directory({"a":tg.file({"contents":"a","dependencies":{"missing":{"node":MISSING}}}),"b":tg.file({"contents":"b","dependencies":{"missing":{"node":MISSING}}})})'
	| str replace --all MISSING $missing
let directory = tg --token $alice.token put $expression | referent node
let files = tg --token $alice.token object children $directory | from json | each {|file| $file | split row '?' | first }
assert equal ($files | length) 2

# Tag the directory, and wait for the capture.
tg --token $alice.token tag put captured $directory --public
success (timeout 30s tg --token $root_token index --capture --database | complete) 'the capture should complete'

# Expire the source permissions and the delegations, so that only the captured permissions remain.
advance_time $local 2min
tg --token $root_token clean
success (tg --token $bob.token get --bytes $directory | complete) 'the capture should record the permission on the directory'
let readable = $files | where {|file| (tg --token $bob.token get --bytes $file | complete | get exit_code) == 0 }
assert equal ($readable | length) 1 'the capture should record the permission on only the first file that it reaches'
