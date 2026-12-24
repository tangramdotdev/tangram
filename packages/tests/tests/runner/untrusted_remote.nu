use ../../util/test.nu *

# A runner must reject a scheduler remote that is not explicitly trusted.
let directory = mktemp --directory
let config_path = $directory | path join config.json
let server_directory = $directory | path join server
for remote in [{ url: 'http://localhost:1' } { trusted: false, url: 'http://localhost:1' }] {
    let config = {
        remotes: { entries: { scheduler: $remote } }
        roles: [api indexer runner]
        runner: { remote: scheduler }
        vfs: false
    }
    $config | to json | save -f $config_path
    let output = tangram -c $config_path -d $server_directory serve | complete
    failure $output 'an untrusted runner remote should prevent startup'
    assert ($output.stderr | str contains 'the runner remote must be trusted')
}
