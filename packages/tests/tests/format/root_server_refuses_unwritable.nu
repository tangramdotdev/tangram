use ../../util/test.nu *

# A server that runs as root refuses to format a module that the user cannot write, and formats the user's own module.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires a server that runs as root'
}

let server = server spawn --root

# Format a module that the user owns.
let path = mktemp --directory
let module = $path | path join 'tangram.ts'
'export default   "formatted"' | save $module
tg format $path
assert equal (open --raw $module) "export default \"formatted\";\n"

# Make the module owned by root, so that the user cannot write it.
'export default   "not formatted"' | save --force $module
sudo -n chown root:root $module
let output = tg format $path | complete
failure $output 'the format should be refused'
assert ($output.stderr | str contains 'Permission denied')
assert equal (open --raw $module) 'export default   "not formatted"'
