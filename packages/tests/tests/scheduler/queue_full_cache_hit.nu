use ../../util/test.nu *

# A local or remote cache hit succeeds without waiting when the scheduler's queue is full.

let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { default: { url: $remote.url } },
	runner: { cpus: 1, overcommit: { cpu: 1 } },
	scheduler: { queue_capacity: 1, default_cpu: 1, default_memory: 1_073_741_824 },
}

let path = artifact {
	tangram.ts: '
		export let local = () => "local";
		export let remote = () => "remote";
	',
}

# Cache one build locally and one at the remote.
let output = tg --url $local.url build $"($path)#local" | complete
success $output 'the local build should succeed'
assert equal ($output.stdout | str trim) '"local"'
tg --url $local.url index

let output = tg --url $remote.url build $"($path)#remote" | complete
success $output 'the remote build should succeed'
assert equal ($output.stdout | str trim) '"remote"'
tg --url $remote.url index

# Fill the local runner and scheduler queue.
let started = tg --url $local.url sandbox create --wait --no-tokens --cpu 1 | referent node
let queued = tg --url $local.url sandbox create --no-tokens --cpu 1 | referent node

# Both the local cache hit and the remote cache hit return while the queue remains full.
let output = timeout 30s tg --url $local.url build $"($path)#local" | complete
success $output 'a local cache hit should succeed while the queue is full'
assert equal ($output.stdout | str trim) '"local"'

let output = timeout 30s tg --url $local.url build $"($path)#remote" | complete
success $output 'a remote cache hit should succeed while the queue is full'
assert equal ($output.stdout | str trim) '"remote"'

assert equal (tg --url $local.url sandbox get $queued | from json | get data.status) starting
