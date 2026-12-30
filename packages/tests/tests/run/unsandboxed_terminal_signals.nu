use ../../util/test.nu *

const driver = path self ../../util/terminal_signals.py

# The terminal sends interrupt and quit directly to the foreground child.
let local = server spawn
let script = r#'
	trap "echo quit" QUIT
	trap "echo interrupt" INT
	trap "echo terminated; exit 17" TERM
	echo ready
	while :; do :; done
'#
python3 $driver tg --quiet run -x /bin/sh -- -c $script
