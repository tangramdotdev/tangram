use ../../util/test.nu *

# Check-in is rejected in multi-server mode.

let local = server spawn --cloud
let path = artifact 'Hello, World!'
let output = tg --url $local.url checkin $path | complete
failure $output
assert ($output.stderr | str contains 'check-in is not supported in multi-server mode')
