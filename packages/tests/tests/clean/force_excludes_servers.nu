use ../../util/test.nu *

# A server that starts in a directory while it is being force cleaned fails and does not run on the partly removed directory, and it starts once the clean ends.

if $nu.os-info.name != 'linux' {
	skip_test 'this test pauses the clean in fusermount3, which only Linux uses'
}

let directory = mktemp -d
let server_directory = $directory | path join 'server'
let config_path = $directory | path join 'config.json'
mkdir $server_directory
'data' | save ($server_directory | path join 'data')
{ server: { directory: $server_directory }, vfs: false } | to json | save $config_path
let tangram = [--config $config_path --no-remotes]
hide-env --ignore-errors TANGRAM_URL TANGRAM_TOKEN

# Pause the clean when it unmounts the VFS, before it removes any file.
let ready = $directory | path join 'ready'
let release = $directory | path join 'release'
^mkfifo $ready $release
let bin = $directory | path join 'bin'
mkdir $bin
$"#!/bin/sh\necho ready > '($ready)'\nread -r line < '($release)'\n" | save ($bin | path join 'fusermount3')
chmod +x ($bin | path join 'fusermount3')
job spawn {
	with-env { PATH: ($env.PATH | prepend $bin) } { tangram ...$tangram clean --force | complete } | job send 0
}
open --raw $ready | collect | ignore

# Try to start a server during the clean, then stop it if it started.
let start = tangram ...$tangram server start | complete
if $start.exit_code == 0 {
	tangram ...$tangram server stop | complete | ignore
}
"release\n" | save --append $release
success (job recv --timeout 30sec) 'the clean should succeed'
failure $start 'a server must not start while the directory is being cleaned'
assert ($start.stderr | str contains 'the directory is being cleaned') $start.stderr
assert (not (($server_directory | path join 'data') | path exists)) 'the data should be removed'

# A server starts after the clean.
success (tangram ...$tangram server start | complete) 'the server should start after the clean'
success (tangram ...$tangram server stop | complete) 'the server should stop'
let status = tangram ...$tangram server status | complete
assert equal ($status.stdout | from json) { status: stopped }
