use ../../util/test.nu *

# A sandbox whose process exits after it is created is destroyed with the error that describes the exit.

if $nu.os-info.name != 'linux' { skip_test 'this test requires linux bind mounts' }

let local = server spawn

# Mount a directory beneath a file, whose target the sandbox process cannot create.
let file = mktemp
let directory = mktemp -d
let mounts = [--mount $'($file):/target,ro' --mount $'($directory):/target/inner,ro']

# Report the setup error to the process that requested the sandbox.
let output = tg run --sandbox ...$mounts --executable /bin/true | complete
failure $output
assert ($output.stderr | str contains 'failed to securely create the bind target')

# Report the same setup error when waiting for the sandbox.
let sandbox = tg sandbox create --no-tokens ...$mounts | referent node
let output = timeout 10s tg sandbox wait $sandbox | complete
success $output
let outcome = $output.stdout | from json
assert equal $outcome.error.message "the sandbox process exited" "waiting for the sandbox should return the error that describes its exit"
assert ($outcome.error.values.stderr | str contains "failed to securely create the bind target") "the error should contain the sandbox process's stderr"

let data = tg sandbox get $sandbox | from json | get data
assert equal $data.status destroyed
assert equal $data.error $outcome.error "the sandbox data should contain the same error"
