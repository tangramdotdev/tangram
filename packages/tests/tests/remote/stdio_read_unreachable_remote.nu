use ../../util/test.nu *

# A stdio read of a process that only an unreachable remote has succeeds if the remote returns while the client retries, and otherwise fails once the retries are exhausted.

let remote = server spawn --name remote
let path = artifact {
	tangram.ts: 'export default () => { console.log("hello"); };'
}
let process = tg --url $remote.url build --detach $path | referent node
tg --url $remote.url wait $process | ignore
tg --url $remote.url index
let local = server spawn --name local --config {
	checkpoints: true,
	remotes: { entries: { default: { url: $remote.url } } },
}
server stop $remote

# The read fails while the remote stays down.
let config = mktemp
{ client: { stream_retry: { backoff: 0.01, jitter: 0, max_delay: 0.05, max_retries: 3 } } } | to json | save -f $config
let output = with-env { TANGRAM_CONFIG: $config } {
	timeout 30s tg --url $local.url process stdio read --no-timeout --streams stdout $process | complete
}
failure $output 'the read should fail while the remote is down'
assert not equal $output.exit_code 124 'the read should not retry forever'

# Start the remote after the first attempt fails to reach it.
let watch = checkpoint watch process.stdio.read.remotes --params { process: $process } --url $local.url
let url = $local.url
let read = job spawn {
	let id = job id
	timeout 30s tg --url $url process stdio read --no-timeout --streams stdout $process | complete | job send --tag $id 0
}
checkpoint wait $watch | ignore
server start $remote | ignore
checkpoint unwatch $watch
let output = job recv --tag $read --timeout 40sec
success $output 'the read should succeed once the remote is back'
assert equal $output.stdout "hello\n"
