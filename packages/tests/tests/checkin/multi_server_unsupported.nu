use ../../util/test.nu *
use ../../util/nats.nu *

# Check-in is rejected in multi-server mode.

let nats = spawn_nats
let local = server spawn --config {
	advanced: { multi_server: true },
	messenger: { kind: nats, url: $nats.url },
}
let path = artifact 'Hello, World!'
let output = tg --url $local.url checkin --no-tokens $path | complete
failure $output
assert ($output.stderr | str contains 'check-in is not supported in multi-server mode')
