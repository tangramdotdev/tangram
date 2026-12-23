use ../../util/test.nu *

# Graceful shutdown stops a started sandbox.
let local = server spawn
let sandbox = tg sandbox create --wait | referent node
kill --signal 2 $local.pid
wait_for_exit $local.pid
let local = server start $local

assert equal (tg sandbox get $sandbox | from json | get status) stopped
tg sandbox destroy --wait $sandbox
