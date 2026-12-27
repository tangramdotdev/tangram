use ../../util/test.nu *

# Make the local scheduler decline the host and the first remote unreachable.
let down = server spawn --name down
let up = server spawn --name up
let local = server spawn --name local --config {
	roles: [api indexer scheduler],
	scheduler: { hosts: [], unplaceable_timeout: null },
}
tg --url $local.url remote put a $down.url
let pid = server_pid $down.directory
kill --signal 2 $pid
wait_for_exit $pid "the remote should stop"

# Report the remote error when no other location accepts the build.
let path = artifact { tangram.ts: 'export default () => "hello";' }
let output = tg --url $local.url build $path | complete
failure $output "the build should fail when the only remote is down"
assert ($output.stderr | str contains "remote")

# Respect an explicit location even when another remote is available.
tg --url $local.url remote put b $up.url
let output = tg --url $local.url build --remote=a $path | complete
failure $output "the build should only try the requested remote"

# Run the build on the second remote.
let output = tg --url $local.url build $path | complete
success $output "the build should skip the unreachable remote"
assert equal $output.stdout "\"hello\"\n"

# Forward the declared streams to the second remote.
let output = "hello\n" | tg --url $local.url run --executable /bin/sh -- -c "cat" | complete
success $output "the run should skip the unreachable remote"
assert equal $output.stdout "hello\n"

# Create a sandbox on the second remote.
let output = tg --url $local.url sandbox create --wait | complete
success $output "the create should skip the unreachable remote"
let sandbox = $output.stdout | str trim | split row '?' | first
let data = tg --url $up.url sandbox get $sandbox | from json
assert equal $data.status 'started'
