use ../../util/test.nu *

# A stopped sandbox keeps exactly its allocated storage across a server restart.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires Linux'
}

let local = server spawn --root --config {
	runner: {
		backend: { kind: builtin, storage_limits: true },
		cpus: 1,
		overcommit: { cpu: 1 },
		sandbox_pool_size: 0,
		sandboxes: 2,
		storage: 67108864,
	},
}

# Allocate 48 MiB to a sandbox that requests up to 64 MiB, then free the other 16 MiB.
let first = tg sandbox create --wait --no-tokens --no-ttl --storage 16777216 | referent node
let second = tg sandbox create --wait --no-tokens --no-ttl --cpu 1 --storage-min 8388608 --storage 67108864 | referent node
tg sandbox stop --wait $second
tg sandbox destroy --wait $first
let local = server restart $local
let stopped = tg sandbox get $second | from json | get data
assert equal $stopped.storage { min: 8388608, max: 67108864 }
assert equal $stopped.allocation.storage { min: 8388608, max: 50331648 }

# Stop a queued restart before the runner can replace the last allocation.
let filler = tg sandbox create --wait --no-tokens --no-ttl --cpu 1 | referent node
tg sandbox start $second
let queued = tg sandbox get $second | from json | get data
assert equal $queued.status starting
assert equal $queued.allocation $stopped.allocation
tg sandbox stop --wait $second
tg sandbox destroy --wait $filler

# Recover the same reservation even though the queued boot never ran.
let local = server restart $local
let recovered = tg sandbox get $second | from json | get data
assert equal $recovered.status stopped
assert equal $recovered.allocation $stopped.allocation

# Only the remaining 16 MiB can be allocated to a new sandbox.
let third = timeout 30s tg sandbox create --wait --no-tokens --no-ttl --storage-min 16777216 --storage 67108864 | referent node
assert equal (tg sandbox get $third | from json | get data.allocation.storage.max) 16777216
tg sandbox destroy --wait $third

# The next boot can use the full original request.
timeout 30s tg sandbox start --wait $second
assert equal (tg sandbox get $second | from json | get data.allocation.storage.max) 67108864
tg sandbox destroy --wait $second
