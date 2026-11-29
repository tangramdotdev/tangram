use ../../util/test.nu *

# A sandboxed process starts with the default action for every signal, even when its server was started with signals ignored.

let server = server spawn --ignore-signals [QUIT USR1]

# Trap each signal and send it to the process itself, which runs the trap only if the signal was not ignored when the process started.
let script = '
	trap "echo QUIT" QUIT
	trap "echo USR1" USR1
	kill -s QUIT $$
	kill -s USR1 $$
'
let output = tg run --sandbox --executable /bin/sh -- -c $script | complete
success $output
assert equal ($output.stdout | lines) [QUIT USR1]
