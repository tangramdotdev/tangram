use ../../util/test.nu *

# A server with a custom listener also accepts clients on the socket in its directory.

# Remove the inherited directory, URL, and token, so that the commands find the server through the config.
hide-env --ignore-errors TANGRAM_DIRECTORY TANGRAM_URL TANGRAM_TOKEN

let directory = mktemp -d
let server_directory = $directory | path join 'server'
let url = $'http+unix://($directory | path join extra | url encode --all)'
let config_path = $directory | path join 'config.json'
{ http: { listeners: [{ url: $url }] }, server: { directory: $server_directory }, vfs: false } | to json | save $config_path
let tangram = [--config $config_path --no-remotes]

let output = tangram ...$tangram server start | complete
success $output 'the server should start'

let output = tangram ...$tangram server status | complete
success $output
let status = $output.stdout | from json
assert equal $status.status started
assert equal $status.manager cli

let output = tangram ...$tangram health | complete
success $output 'a client should reach the server through its directory'

let socket = $'http+unix://($server_directory | path join socket | url encode --all)'
success (tangram ...$tangram --url $socket health | complete)
failure (tangram ...$tangram --url $socket server status | complete) 'even a matching URL selects a client'

let output = tangram ...$tangram --url $url health | complete
success $output 'a client should reach the server through the custom listener'

let output = tangram ...$tangram server stop | complete
success $output 'the server should stop'

let output = tangram ...$tangram server status | complete
success $output
assert equal ($output.stdout | from json) { status: stopped }
