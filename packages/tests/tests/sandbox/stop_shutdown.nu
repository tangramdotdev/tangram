use ../../util/test.nu *

# Graceful shutdown preserves a started sandbox on a detachable backend.
let local = server spawn
let sandbox = tg sandbox create --wait | referent node
kill --signal 2 $local.pid
wait_for_exit $local.pid
let local = server start $local

let expected = if $nu.os-info.name == 'linux' { 'started' } else { 'stopped' }
assert equal (tg sandbox get $sandbox | from json | get status) $expected
tg sandbox destroy --wait $sandbox
