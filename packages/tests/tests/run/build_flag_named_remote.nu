use ../../util/test.nu *

# A local run must fetch the executable from the named build remote without a default remote.
let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: { entries: { builder: { url: $remote.url } } }
}
let path = artifact {
	tangram.ts: 'export default () => tg.file("#!/bin/sh\necho hello", { executable: true });'
}

let output = tg run -b --build-remote=builder --no-sandbox $path | complete
success $output
assert equal $output.stdout "hello\n"
