use ../../util/test.nu *

# Getting a group succeeds when a remote has it, even if a later remote fails, and reports the failure when no remote has the group.

let remote_alpha = server spawn --cloud --name remote-alpha
let remote_zeta = server spawn --cloud --name remote-zeta
let local = server spawn --name local --config {
	remotes: {
		entries: {
			alpha: { url: $remote_alpha.url }
			zeta: { url: $remote_zeta.url }
		}
	}
}

tg --url $remote_alpha.url group create foo | ignore

let pid = server_pid $remote_zeta.directory
kill --signal 2 $pid
wait_for_exit $pid "the zeta remote should stop"

let output = tg --url $local.url get foo | complete
success $output

let output = tg --url $local.url get missing | complete
failure $output
assert ($output.stderr | str contains "remote = zeta")
