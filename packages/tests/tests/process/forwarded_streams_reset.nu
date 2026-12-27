use ../../util/test.nu *

# A server that reads a status, children, and the processes of a sandbox from a remote opens the streams again itself after their connections close.

const proxy_path = path self ../../util/process_attach_proxy.js
let remote = server spawn --name remote
let port = port
let log = mktemp
let ready = mktemp -d | path join ready
^mkfifo $ready
let socket = $remote.directory | path join socket
let proxy = job spawn { node $proxy_path $socket $port $log $ready reset-body-first:status,children,sandbox-status,sandbox-processes }
success (timeout 30s cat $ready | complete) "the proxy should listen"
let local = server spawn --name local --config { remotes: { entries: { default: { url: $'http://127.0.0.1:($port)' } } } }

# Build a process with a child on the remote.
let path = artifact {
	tangram.ts: '
		export default async () => await tg.build(child);
		export const child = () => "child";
	'
}
let process = tg --url $remote.url build --detach $path | referent node
success (tg --url $remote.url wait $process | complete) "the build should finish"
let sandbox = tg --url $remote.url process get $process | from json | get sandbox

# Disable the client's retries of streams, so that only the server can open a stream again.
let config = mktemp --suffix .json
{ client: { stream_retry: { max_retries: 0 } } } | to json | save -f $config

# Read each stream through the proxy, which closes the first stream of each after its first byte.
let output = tg --config $config --url $local.url process status --timeout 0 $process | complete
success $output "the process status read should survive the reset"
assert equal ($output.stdout | from json | get status | last) finished
let output = tg --config $config --url $local.url process children $process | complete
success $output "the children read should survive the reset"
assert equal ($output.stdout | from json | length) 1
let output = tg --config $config --url $local.url sandbox status --timeout 0 $sandbox | complete
success $output "the sandbox status read should survive the reset"
let output = tg --config $config --url $local.url sandbox processes $sandbox | complete
success $output "the sandbox processes read should survive the reset"
assert (($output.stdout | from json | length) > 0) "the sandbox's processes should be listed"
let resets = open $log | lines | where { str starts-with 'reset ' }
assert equal ($resets | sort) ['reset body children' 'reset body sandbox-processes' 'reset body sandbox-status' 'reset body status'] "the proxy should reset each stream once"
job kill $proxy
