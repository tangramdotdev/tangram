use ../../util/test.nu *

# A server refuses to start when the runner's remotes name a remote that is not configured, or when both remote and remotes are set.

let local = server spawn --config { remotes: { foo: { url: "http://localhost:9999" } } }
server stop $local

# Run the server without tracing, so that its stderr holds only the error report.
let config = open $local.config_path
$config | upsert runner.remotes [foo, missing] | to json | save -f $local.config_path
let output = tangram -c $local.config_path -d $local.directory serve --tracing off | complete
failure $output "the server must reject an unknown remote name"
assert ($output.stderr | str contains "failed to find the remote of the runner's remote") $"the error should name the missing remote: ($output.stderr)"
assert ($output.stderr | str contains "missing") $"the error should name the missing remote: ($output.stderr)"

# Set both remote and remotes.
$config | upsert runner.remote foo | upsert runner.remotes [foo] | to json | save -f $local.config_path
let output = tangram -c $local.config_path -d $local.directory serve --tracing off | complete
failure $output "the server must reject both remote and remotes"
assert ($output.stderr | str contains "duplicate field") $"the error should report the duplicate field: ($output.stderr)"
