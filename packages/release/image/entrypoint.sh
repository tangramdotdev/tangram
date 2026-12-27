#!/bin/sh
set -u

# Find the command without changing the arguments passed to Tangram.
find_command() {
	while [ "$#" -gt 0 ]; do
		case "$1" in
			-c | --config | -d | --directory | -r | --remotes | --trusted-remotes | --token | --tracing | -u | --url)
				[ "$#" -ge 2 ] || return 1
				shift 2
				;;
			-- | -)
				break
				;;
			-*)
				shift
				;;
			serve | server)
				return 1
				;;
			*)
				break
				;;
		esac
	done
	command_args=$#
}

# Run server commands directly.
find_command "$@" || exec tangram "$@"

# Forward a signal to the command.
child=
forward() {
	if [ -n "$child" ]; then
		kill -s "$1" "$child" 2>/dev/null
	fi
}
trap 'forward HUP' HUP
trap 'forward INT' INT
trap 'forward QUIT' QUIT
trap 'forward TERM' TERM

# Run the command in the background with the shell's standard input and with the default actions for SIGINT and SIGQUIT, which the shell otherwise ignores in background commands. The command starts a server if it needs one, because the image sets TANGRAM_START.
exec 3<&0
env --default-signal=INT,QUIT tangram "$@" <&3 3<&- &
child=$!
exec 3<&-

# Wait for the command to exit, and wait again when a trapped signal interrupts the wait before the command has been reaped.
while :; do
	wait "$child"
	status=$?
	if ! kill -0 "$child" 2>/dev/null; then
		break
	fi
done

# Move the global arguments to the end, then drop the command and its arguments.
globals=$(($# - command_args))
while [ "$globals" -gt 0 ]; do
	set -- "$@" "$1"
	shift
	globals=$((globals - 1))
done
shift "$command_args"

# Ignore cleanup errors, including the refusal to stop a server selected by URL.
tangram "$@" server stop >/dev/null 2>&1
exit "$status"
