use ../../util/test.nu *

# CLI, file, and standard input socket inputs preserve the workload's standard streams.
if $nu.os-info.name != 'linux' { skip_test 'this test requires linux' }
let tangram = which tangram | first | get path
let program = which 'true' | first | get path
const helper = path self ../../util/run_config.py
let script = 'read line; test "$line" = provided; test "$TEST" = "value with spaces"; printf "output\n"; printf "error\n" >&2; exit 7'
{
    backend: { kind: builtin },
    command: { args: [/bin/sh -ec $script], env: { TEST: 'value with spaces' } },
} | to json | save config.json
let outputs = [
    ("provided\n" | ^tangram sandbox run --backend builtin --clearenv --setenv TEST 'value with spaces' -- /bin/sh -ec $script | complete),
    ("provided\n" | ^tangram sandbox run --config config.json | complete),
    ("provided\n" | ^python3 $helper $tangram config.json | complete),
]
for output in $outputs {
    assert equal $output.exit_code 7
    assert equal $output.stdout "output\n"
    assert equal $output.stderr "error\n"
}

# A configuration file cannot be combined with launch options.
for arguments in [[--config config.json --backend builtin] [--config config.json -- /bin/true]] {
    let output = ^tangram sandbox run ...$arguments | complete
    failure $output
    assert ($output.stderr | str contains 'cannot combine --config with launch options')
}
'{invalid' | save invalid.json
failure (^tangram sandbox run --config invalid.json | complete)
{ backend: { kind: builtin }, unknown: true, command: { args: [/bin/true] } } | to json | save unknown.json
failure (^tangram sandbox run --config unknown.json | complete)

# A standard input that is not a socket fails.
failure ('' | ^tangram sandbox run | complete)
failure (open --raw config.json | ^tangram sandbox run | complete)

# Receiving a configuration larger than a socket buffer does not block launch.
let environment = 0..63 | each { |index| { key: $'KEY_($index)', value: ('' | fill --width 4096 --character x) } } | transpose -r -d
{ backend: { kind: builtin }, command: { args: [$program], env: $environment } } | to json | save large.json
success ('' | ^python3 $helper $tangram large.json | complete)
