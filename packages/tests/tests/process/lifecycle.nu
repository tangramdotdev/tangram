use ../../util/test.nu *
use ../../util/lifecycle.nu *

# Every process method can be called at every stage of a process's lifecycle.

let local = server spawn --config {
	runner: { capacity: { cpus: 1 }, overcommit: { cpu: 1 } },
	scheduler: { defaults: { cpu: 1, memory: 1_073_741_824 } },
}

let commands = lifecycle_commands
process_lifecycle $commands
