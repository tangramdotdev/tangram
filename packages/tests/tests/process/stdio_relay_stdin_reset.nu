use ../../util/test.nu *

# A stdin relay whose response body fails mid-stream is reopened, so every byte arrives exactly once.

const proxy_path = path self ../../util/stdio_reset_proxy.js

let root_token = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}

# Route the runner's requests to the remote through a proxy that resets its first stdin read once.
let port = port
let log = mktemp
let ready = mktemp -d | path join ready
^mkfifo $ready
let socket = $remote.directory | path join socket
let proxy = job spawn { node $proxy_path $socket $port read 1048576 $log $ready }
success (timeout 30s cat $ready | complete) "the proxy should listen"
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $'http://127.0.0.1:($port)' } } },
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $root_token, url: $remote.url } } },
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			await tg.run`read line; printf "%s\\n%s\\n" "\${#line}" "\$line"`.sandbox().stdio("inherit");
		}
	',
}
let line = "" | fill --character x --width 4194304
let output = $"($line)\n" | timeout 60s tg --url $local.url run --remote $path | complete
job kill $proxy
success $output
assert ((open --raw $log | lines | length) == 1) "the runner's stdin read must be reset"
let lines = $output.stdout | lines
assert equal ($lines | first) "4194304"
assert (($lines | get 1) == $line) "every byte must arrive exactly once"
