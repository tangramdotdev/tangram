use ../../util/test.nu *

let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } }
}
let path = artifact {
	tangram.ts: 'export default (message = "hello") => tg.file(`#!/bin/sh\necho ${message}`, { executable: true });'
}

# Cache the build only on the remote.
tg build --remote $path | ignore
tg --url $remote.url index

# A build location alone leaves the run unsandboxed.
let output = tg run -b --build-remote --build-cached --no-sandbox $path | complete
success $output
assert equal $output.stdout "hello\n"

# The build inherits the run location by default.
let output = tg run -b --remote --build-cached --detach --raw $path | from json
assert equal $output.location remote
tg wait $output.process | ignore

# Cache a different build only on the local server and run its output remotely.
tg build --local -a local $path | ignore
tg index
let args = [-b --remote --build-cached --build-arg-string local]
failure (tg run ...$args $path | complete)
for flags in [[--build-local] [--build-location local]] {
	let output = tg run ...$args ...$flags --detach --raw $path | from json
	assert equal $output.location remote
	tg wait $output.process | ignore
}
