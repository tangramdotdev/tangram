use ../../util/test.nu *

# The commands that act on the server's directory refuse a URL, given by `--url` or `TANGRAM_URL`, and leave both the server at the URL and the server in the directory running with their data.

# Remove the inherited URL and token, so that the commands find the servers through their configs.
hide-env --ignore-errors TANGRAM_URL TANGRAM_TOKEN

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
let commands = [
	[server stop]
	[server stop --force]
	[server restart]
	[server start]
	[server log]
	[clean --force]
]
for command in $commands {
	let output = tangram ...$one.tangram --url $two.url ...$command | complete
	failure $output $'`($command | str join " ")` should refuse `--url`'
	assert ($output.stderr | str contains 'does not accept a server URL') $output.stderr
	assert ($output.stderr | str contains '`--directory`') $output.stderr
	let output = with-env { TANGRAM_URL: $two.url } { tangram ...$one.tangram ...$command | complete }
	failure $output $'`($command | str join " ")` should refuse `TANGRAM_URL`'
	assert ($output.stderr | str contains 'does not accept a server URL') $output.stderr
}

# Both servers are the same processes and have their data.
for server in $servers {
	assert equal (tangram ...$server.tangram server status | from json) $server.status
	success (tangram ...$server.tangram get $server.object | complete) 'the server should have its data'
}

# The status of the server at the URL omits the manager and the pid of the server in the directory.
let output = tangram ...$one.tangram --url $two.url server status | complete
success $output
assert equal ($output.stdout | from json) { status: started }

# An explicit directory overrides the URL in the environment.
let output = with-env { TANGRAM_URL: $two.url } {
	tangram ...$one.tangram --directory $one.directory server stop | complete
}
success $output 'the server in the directory should stop'
assert equal (tangram ...$one.tangram server status | from json) { status: stopped }
assert equal (tangram ...$two.tangram server status | from json) $two.status

success (tangram ...$two.tangram server stop | complete) 'the server should stop'
