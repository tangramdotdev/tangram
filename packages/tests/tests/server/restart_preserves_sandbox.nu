use ../../util/test.nu *

# A CLI-managed server preserves its sandbox on restart and stops it on shutdown.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires the Linux builtin backend'
}

let directory = mktemp -d
let config_path = $directory | path join 'config.json'
{ vfs: false, runner: { sandbox_pool_size: 0 } } | to json | save $config_path
let args = [--config $config_path --directory ($directory | path join 'server') --no-remotes]
tangram ...$args server start
let sandbox = tangram ...$args sandbox create --no-ttl --wait | referent node
tangram ...$args server restart
let output = timeout 30s tangram ...$args run $'--sandbox=($sandbox)' --executable /bin/sh -- -c 'echo alive'
assert equal ($output | str trim) alive

tangram ...$args server stop
tangram ...$args server start
assert equal (tangram ...$args sandbox get $sandbox | from json | get status) stopped
tangram ...$args sandbox destroy --wait $sandbox
tangram ...$args server stop
