use ../../util/test.nu *

# A sandbox is usable after a graceful restart.

let local = server spawn

let sandbox = tg sandbox create --wait | referent node
kill --signal 2 $local.pid
wait_for_exit $local.pid
let local = server start $local

if $nu.os-info.name != "linux" { tg sandbox start --wait $sandbox }
assert equal (tg sandbox get $sandbox | from json | get status) started "the sandbox should be started after the restart"
tg sandbox destroy --wait $sandbox
