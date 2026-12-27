use ../../util/test.nu *

# The commands that act on the server's directory refuse a URL, given by the command line, environment, or config, and leave both the server at the URL and the server in the directory running with their data.

# Remove the inherited directory, URL, and token, so that the commands find the servers through their configs.
hide-env --ignore-errors TANGRAM_DIRECTORY TANGRAM_URL TANGRAM_TOKEN

# Start two servers, and put an object in each.
let servers = [one two] | each { |name|
	let directory = mktemp -d
	let server_directory = $directory | path join 'server'
	let config_path = $directory | path join 'config.json'
	{ server: { directory: $server_directory }, vfs: false } | to json | save $config_path
	let tangram = [--config $config_path --no-remotes]
	success (tangram ...$tangram server start | complete) 'the server should start'
	let object = tangram ...$tangram put $"tg.file\(\"($name)\"\)" | referent node
	let status = tangram ...$tangram server status | from json
	{ directory: $server_directory, object: $object, status: $status, tangram: $tangram, url: $'http+unix://($server_directory | url encode --all)%2Fsocket' }
}
let one = $servers.0
let two = $servers.1

# Run each command with the first server's config and the second server's URL.
let config = mktemp
{ client: { url: $two.url }, server: { directory: $one.directory }, vfs: false } | to json | save -f $config
let commands = [
	[server stop]
	[server stop --force]
	[server restart]
	[server start]
	[server status]
	[server log]
	[clean --force]
]
for command in $commands {
	let output = tangram ...$one.tangram -d $one.directory --url $two.url ...$command | complete
	failure $output $'`($command | str join " ")` should refuse `--url`'
	assert ($output.stderr | str contains 'does not accept a server URL') $output.stderr
	assert ($output.stderr | str contains '`--directory`') $output.stderr
	let output = with-env { TANGRAM_DIRECTORY: $one.directory, TANGRAM_URL: $two.url } { tangram ...$one.tangram ...$command | complete }
	failure $output $'`($command | str join " ")` should refuse `TANGRAM_URL`'
	assert ($output.stderr | str contains 'does not accept a server URL') $output.stderr
	let output = tangram -c $config --no-remotes ...$command | complete
	failure $output $'`($command | str join " ")` should refuse `client.url`'
	assert ($output.stderr | str contains 'does not accept a server URL') $output.stderr
}

# Both servers are the same processes and have their data.
for server in $servers {
	assert equal (tangram ...$server.tangram server status | from json) $server.status
	success (tangram ...$server.tangram get $server.object | complete) 'the server should have its data'
}

# A URL wins within a level, and a directory overrides a URL at a lower level.
success (tangram -c $config --no-remotes get $two.object | complete)
success (tangram -c $config --no-remotes -d $one.directory -u $two.url get $two.object | complete)
with-env { TANGRAM_DIRECTORY: $one.directory } {
	success (tangram -c $config --no-remotes get $one.object | complete)
	assert equal (tangram -c $config server status | from json) $one.status
}
with-env { TANGRAM_DIRECTORY: $one.directory, TANGRAM_URL: $two.url } {
	success (tangram ...$one.tangram get $two.object | complete)
	success (tangram ...$one.tangram -d $one.directory get $one.object | complete)
}

# An explicit directory overrides the URL in the environment.
let output = with-env { TANGRAM_URL: $two.url } {
	tangram ...$one.tangram --directory $one.directory server stop | complete
}
success $output 'the server in the directory should stop'
assert equal (tangram ...$one.tangram server status | from json) { status: stopped }
assert equal (tangram ...$two.tangram server status | from json) $two.status

success (tangram ...$two.tangram server stop | complete) 'the server should stop'
