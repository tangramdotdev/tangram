use ../../util/test.nu *

# A server that runs as root refuses to load a module at a path that only root can read, or to resolve an import in a directory that only root can search, for a user who cannot read them.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires a server that runs as root'
}

let server = server spawn --root
let socket = $server.directory | path join 'socket'
let headers = { Accept: 'application/json', Content-Type: 'application/json' }

# Create a package with a module and a dependency that the user owns.
let path = mktemp --directory
let module = $path | path join 'tangram.ts'
'import dependency from "./dependency"; export default dependency;' | save $module
mkdir ($path | path join 'dependency')
'export default 42;' | save ($path | path join 'dependency' 'tangram.ts')

# Load and resolve as the user.
let load = { module: { kind: 'typescript', referent: { node: $module } } } | to json --raw
let resolve = {
	import: { reference: './dependency' }
	referrer: { kind: 'typescript', referent: { node: $module } }
} | to json --raw
let output = http post --full --allow-errors --headers $headers --unix-socket $socket 'http://localhost/modules/load' $load
assert equal $output.status 200
assert ($output.body.text | str contains 'export default dependency;')
let output = http post --full --allow-errors --headers $headers --unix-socket $socket 'http://localhost/modules/resolve' $resolve
assert equal $output.status 200
assert equal $output.body.module.referent.node ($path | path join 'dependency' 'tangram.ts')

# Make the module readable only by root, and the dependency's directory searchable only by root.
sudo -n sh -c 'chown root:root "$1" "$2" && chmod 600 "$1" && chmod 700 "$2"' sh $module ($path | path join 'dependency')

# Loading and resolving are refused.
let output = http post --full --allow-errors --headers $headers --unix-socket $socket 'http://localhost/modules/load' $load
assert ($output.status != 200) 'the load should be refused'
assert ($output.body | to json | str contains 'Permission denied')
let output = http post --full --allow-errors --headers $headers --unix-socket $socket 'http://localhost/modules/resolve' $resolve
assert ($output.status != 200) 'the resolve should be refused'
assert ($output.body | to json | str contains 'Permission denied')
let check = {
	modules: [
		{ kind: 'typescript', referent: { node: ($path | path join 'dependency' 'tangram.ts') } }
	]
} | to json --raw
let output = http post --full --allow-errors --headers $headers --unix-socket $socket 'http://localhost/check' $check
assert ($output.status != 200) 'the check should be refused'
assert ($output.body | to json | str contains 'Permission denied')

# Return the directory to the user, so that the test's directories can be removed.
sudo -n chown -R $'(^id -u | str trim):(^id -g | str trim)' ($path | path join 'dependency')
