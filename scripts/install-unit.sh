#!/usr/bin/env bash
set -eu

source_path=$1
unit=$2
executable=$3

unit_runs() {
	local pid
	pid=$(systemctl show --property MainPID --value -- "$unit") || return 1
	[[ /proc/$pid/exe -ef "$executable" ]]
}

if ! unit_runs; then
	echo "could not verify that $unit is running $executable" >&2
	exit 1
fi

# Stage both files on the same filesystem as the executable.
stage=$(mktemp -d -- "$(dirname -- "$executable")/.tangram-install.XXXXXXXX")
finish() {
	local status=$?
	trap '' HUP INT TERM
	set +e
	if [[ $status != 0 && -e "$stage/previous" && ! "$stage/previous" -ef "$executable" ]]; then
		echo "restoring $executable from $stage/previous" >&2
		# Keep the previous executable if it cannot be restored, and report a unit that does not restart.
		if ! mv -fT -- "$stage/previous" "$executable"; then
			echo "failed to restore $executable, whose previous version remains at $stage/previous" >&2
			exit "$status"
		fi
		if ! systemctl restart -- "$unit"; then
			echo "restored $executable, but failed to restart $unit" >&2
		fi
	fi
	rm -r -- "$stage"
	exit "$status"
}
trap finish EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
install -m 755 -- "$source_path" "$stage/new"
ln -- "$executable" "$stage/previous"
mv -fT -- "$stage/new" "$executable"
systemctl restart -- "$unit"

# Wait for exec in units that report a successful restart before the process starts.
deadline=$((SECONDS + 10))
until unit_runs; do
	if (( SECONDS >= deadline )); then
		echo "$unit did not start $executable" >&2
		exit 1
	fi
	sleep 0.2
done

healthy() {
	local url=$1 deadline=$((SECONDS + 60)) remaining
	while (( (remaining = deadline - SECONDS) > 0 )); do
		if timeout --foreground --kill-after=2 "${remaining}s" "$executable" --no-start --url "$url" health >/dev/null 2>&1; then
			return 0
		fi
		sleep 1
	done
	return 1
}
if [[ $# == 4 ]] && ! healthy "$4"; then
	echo "the server at $4 did not become healthy" >&2
	exit 1
fi
echo "installed $executable and restarted $unit" >&2
