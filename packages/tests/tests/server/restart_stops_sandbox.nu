use ../../util/test.nu *

# A CLI restart gracefully stops the sandbox before starting a new server.
let directory = mktemp -d
let config_path = $directory | path join 'config.json'
{ vfs: false, runner: { sandbox_pool_size: 0 } } | to json | save $config_path
let args = [--config $config_path --directory ($directory | path join 'server') --no-remotes]
tangram ...$args server start
let sandbox = tangram ...$args sandbox create --no-ttl --wait | referent node
tangram ...$args server restart
assert equal (tangram ...$args sandbox get $sandbox | from json | get status) stopped
tangram ...$args sandbox destroy --wait $sandbox
tangram ...$args server stop
