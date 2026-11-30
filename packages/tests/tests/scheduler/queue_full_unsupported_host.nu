use ../../util/test.nu *

# A spawn for a host that the scheduler does not accept fails while the queue is full, instead of waiting for room in the queue.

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
assert ($output.exit_code != 124) 'the spawn should not wait for room in the queue'
