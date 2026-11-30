use ../../util/test.nu *

# A spawn for a host that the scheduler does not accept fails with an error that names the host, even while the queue is full.

let local = server spawn --config {
	runner: { cpus: 1, overcommit: { cpu: 1 } },
	scheduler: { queue_capacity: 1, default_cpu: 1, default_memory: 1_073_741_824 },
}
let started = tg sandbox create --wait --no-tokens --cpu 1 | referent node
let queued = tg sandbox create --no-tokens --cpu 1 | referent node

let path = artifact {
	tangram.ts: 'export default () => "hello";',
}
let output = timeout 30s tg build --host not-a-real-host $path | complete
failure $output 'a spawn for an unsupported host should fail'
assert ($output.stderr | str contains "no location accepts the process's host")
assert ($output.stderr | str contains "not-a-real-host")
