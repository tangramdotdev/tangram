use ../../util/test.nu *

# A client command with `--start` and a URL does not start, stop, or restart the server in the directory, because the server at the URL is another server.

# Remove the inherited directory, URL, and token, so that the commands find the server through the config.
hide-env --ignore-errors TANGRAM_DIRECTORY TANGRAM_URL TANGRAM_TOKEN

let directory = mktemp -d
let server_directory = $directory | path join 'server'
let config_path = $directory | path join 'config.json'
{ server: { directory: $server_directory }, vfs: false } | to json | save $config_path
let tangram = [--config $config_path --no-remotes]

# A command fails to connect to a URL at which no server listens, and does not start the server in the directory.
let absent = $'http+unix://($directory | path join 'absent' | url encode --all)'
let output = tangram ...$tangram --start --url $absent health | complete
failure $output 'the command should fail without a server at the URL'
assert ($output.stderr | str contains 'failed to connect to the server') $output.stderr
assert equal (tangram ...$tangram server status | from json) { status: stopped }

# A configured URL also prevents automatic startup unless the command selects a directory.
let client_config = $directory | path join 'client.json'
{ client: { start: true, url: $absent }, server: { directory: $server_directory }, vfs: false } | to json | save $client_config
failure (tangram -c $client_config --no-remotes health | complete)
assert equal (tangram ...$tangram server status | from json) { status: stopped }
success (tangram -c $client_config --no-remotes -d $server_directory health | complete) 'the directory should allow automatic startup'
let status = tangram ...$tangram server status | from json

# Start another local server that reports a different version.
let port = mktemp
let supervisor = mktemp -d
track_supervisor $supervisor
let source = '
import { createServer } from "node:http2";
import { closeSync, writeFileSync, writeSync } from "node:fs";
const server = createServer();
server.on("stream", stream => {
    stream.respond({ ":status": 200, "content-type": "application/json" });
    stream.end(JSON.stringify({ version: "old-test-version", diagnostics: [] }));
});
server.listen(0, "localhost", () => {
    writeFileSync(process.argv[1], String(server.address().port));
    writeSync(3, new Uint8Array([0]));
    closeSync(3);
});
'
tangram_tests_supervisor start --directory $supervisor --name server --ready-fd 3 -- node --input-type=module -e $source $port
let url = $'http://localhost:(open --raw $port | str trim)'

# A command warns about the version of the server at the URL, and leaves the server in the directory running.
let output = tangram ...$tangram --start --url $url health --fields version | complete
success $output
assert ($output.stdout | str contains 'old-test-version') $output.stdout
assert ($output.stderr | str contains 'differs from the CLI version') $output.stderr
assert (not ($output.stderr | str contains 'restarting the local server')) $output.stderr
assert equal (tangram ...$tangram server status | from json) $status

success (tangram ...$tangram server stop | complete) 'the server should stop'
