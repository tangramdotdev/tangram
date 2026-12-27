use ../../util/test.nu *

# While a process holds the lock in the server's directory with an empty lock file, as a server that is starting does, the status is unavailable, stopping fails, and force cleaning fails without removing anything.

let directory = mktemp -d
let server_directory = $directory | path join 'server'
let config_path = $directory | path join 'config.json'
mkdir $server_directory
'data' | save ($server_directory | path join 'data')
{ server: { directory: $server_directory }, vfs: false } | to json | save $config_path
let tangram = [--config $config_path --no-remotes]
hide-env --ignore-errors TANGRAM_URL TANGRAM_TOKEN

# Hold the lock until the test releases it.
let ready = $directory | path join 'ready'
let release = $directory | path join 'release'
^mkfifo $ready $release
let script = '
import fcntl, sys
with open(sys.argv[1], "w") as lock:
	fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
	with open(sys.argv[2], "w") as ready:
		ready.write("ready")
	with open(sys.argv[3]) as release:
		release.read()
'
job spawn {
	^python3 -c $script ($server_directory | path join 'lock') $ready $release | complete | job send 0
}
open --raw $ready | collect | ignore

let status = tangram ...$tangram server status | complete
let stop = tangram ...$tangram server stop | complete
let clean = tangram ...$tangram clean --force | complete

# Release the lock before asserting.
'' | save --append $release
success (job recv --timeout 10sec) 'the process that holds the lock should exit after it is released'

success $status
assert equal ($status.stdout | from json) { status: unavailable }
failure $stop 'stopping should fail while the server is starting'
assert ($stop.stderr | str contains 'a server is starting or stopping, or the directory is being cleaned') $stop.stderr
failure $clean 'force cleaning should fail while another process holds the lock'
assert equal (open ($server_directory | path join 'data')) 'data' 'the directory should be unchanged'

# Force cleaning succeeds once the lock is released.
success (tangram ...$tangram clean --force | complete)
assert (not ($server_directory | path exists)) 'the directory should be removed'
