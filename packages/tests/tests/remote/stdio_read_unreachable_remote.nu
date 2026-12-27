use ../../util/test.nu *

# An unreachable remote fails a lookup even when stream retries are unlimited.

let remote = server spawn --name remote
let path = artifact {
	tangram.ts: 'export default () => { console.log("hello"); };'
}
let process = tg --url $remote.url build --detach $path | referent node
tg --url $remote.url wait $process | ignore
tg --url $remote.url index
let sandbox = tg --url $remote.url sandbox create --wait --no-ttl | referent node
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } },
}
server stop $remote

# Fail the lookup when the remote is unreachable.
for command in [[wait] [output] [status] [stdio read --no-timeout --streams stdout]] {
	let output = timeout 30s tg --url $local.url process ...$command $process | complete
	failure $output 'the lookup should fail while the remote is down'
	assert not equal $output.exit_code 124 'the lookup should not retry forever'
	assert ($output.stderr | str contains 'remote') 'the error should identify the failed remote'
}

let output = timeout 30s tg --url $local.url sandbox wait $sandbox | complete
failure $output 'the sandbox wait should fail while the remote is down'
assert not equal $output.exit_code 124 'the sandbox wait should not retry forever'
assert ($output.stderr | str contains 'remote') 'the error should identify the failed remote'

# A new lookup can reach the remote once it returns.
server start $remote | ignore
let output = timeout 30s tg --url $local.url process stdio read --no-timeout --streams stdout $process | complete
success $output 'the read should succeed once the remote is back'
assert equal $output.stdout "hello\n"
