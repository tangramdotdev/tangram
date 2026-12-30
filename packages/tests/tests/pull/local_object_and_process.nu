use ../../util/test.nu *

# A pull of a stored object and a stored process together takes the local path.

let local = server spawn

let object = tg put 'tg.file("stored object")' | referent node
let path = artifact { tangram.ts: 'export default () => "done";' }
let process = tg spawn $path | referent node
tg wait $process | ignore
tg index

# No remote is configured, so the pull succeeds only through the local path.
let output = tg --no-quiet pull --raw --no-process-error-objects --no-process-output-objects $object $process | complete
success $output
assert equal ($output.stdout | from json | columns | sort) [skipped transferred]
