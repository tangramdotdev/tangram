use ../../util/test.nu *

# A sandbox starts with the largest allocation that fits and keeps it for the boot.
if $nu.os-info.name != 'linux' or not ('/usr/bin/python3' | path exists) {
	skip_test 'this test requires Linux and Python'
}
if (^nproc | str trim | into int) < 2 {
	skip_test 'this test requires at least two CPUs'
}

let local = server spawn --config {
	runner: {
		backend: { kind: builtin },
		cpus: 2,
		memory: 402653184,
		overcommit: { cpu: 1 },
		sandboxes: 4,
		storage: 100663296,
	},
}
let mounts = [/usr /lib /lib64 /bin] | where { path exists } | each {|path| [--mount $'($path | path expand):($path),ro'] } | flatten
let cpus = {|sandbox| tg run --no-tokens $'--sandbox=($sandbox)' --executable /usr/bin/python3 -- -c 'import os; print(len(os.sched_getaffinity(0)))' | str trim | into int }

# Leave one CPU, 256 MiB of memory and 64 MiB of storage available.
let first = tg sandbox create --wait --no-tokens --no-ttl --cpu 1 --memory 134217728 --storage 33554432 | referent node
let args = [--no-tokens --no-ttl --cpu-min 0.5 --cpu-max 4 --memory-min 134217728 --memory 536870912 --storage-min 16777216 --storage 134217728]
let second = timeout 30s tg sandbox create --wait ...$args ...$mounts | referent node
let data = tg sandbox get $second | from json | get data
assert equal $data.cpu { min: 0.5, max: 4 }
assert equal $data.memory { min: 134217728, max: 536870912 }
assert equal $data.storage { min: 16777216, max: 134217728 }
assert equal $data.allocation.cpu { min: 0.5, max: 1 }
assert equal $data.allocation.memory { min: 134217728, max: 268435456 }
assert equal $data.allocation.storage { min: 16777216, max: 67108864 }
assert equal (do $cpus $second) 1

# A zero minimum still requires a positive allocation.
let waiting = tg sandbox create --no-tokens --no-ttl --cpu 1 | referent node
let queued = tg sandbox get $waiting | from json | get data
assert equal $queued.status starting
assert equal $queued.allocation? null
tg sandbox destroy --wait $first
tg sandbox status --until started $waiting | ignore
tg sandbox destroy --wait $waiting
assert equal (do $cpus $second) 1

# The next boot can use more capacity, up to the runner's hardware width.
tg sandbox stop --wait $second
let stopped = tg sandbox get $second | from json | get data
assert equal $stopped.allocation $data.allocation
timeout 30s tg sandbox start --wait $second
assert equal (do $cpus $second) 2
let restarted = tg sandbox get $second | from json | get data
assert equal $restarted.cpu $data.cpu
assert equal $restarted.memory $data.memory
assert equal $restarted.storage $data.storage
assert equal $restarted.allocation.cpu.max 2
assert equal $restarted.allocation.memory.max 402653184
assert equal $restarted.allocation.storage.max 100663296

# An allocation below the requested memory maximum still limits the workload.
let process = tg spawn --no-tokens $'--sandbox=($second)' --executable /usr/bin/python3 -- -c 'bytearray(448 * 1024 * 1024)' | referent node
let result = tg wait $process | from json
let error = tg get --depth inf --no-tokens $result.error
assert ($error | str contains 'the sandbox exceeded its memory max')
tg sandbox destroy --wait $second | complete | ignore
