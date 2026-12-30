use ../../util/test.nu *

let local = server spawn

# Create a lock and then remove the only dependency.
let dependency = artifact { tangram.ts: 'export default 1;' }
tg tag -p a/1.0.0 $dependency
let path = artifact { tangram.ts: 'import a from "a/^1";' }
tg checkin $path | ignore
'export default () => tg.file("#!/bin/sh\nexit 0", { executable: true });' | save -f ($path | path join tangram.ts)

let output = tg run --build --locked $path | complete
failure $output
assert ($output.stderr | str contains 'the lock is out of date')
success (tg run --build $path | complete)
