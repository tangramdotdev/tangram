use ../../util/test.nu *

# A file with a tag dependency that is a module by its module xattr, though not by its name, has no lockfile: the default lock mode writes a lockattr, and --lock=file fails.

let local = server spawn

let path = artifact {
	foo.tg.ts: ''
	bar.ts: (file --xattrs { "user.tangram.module": "typescript" } '
		import "foo"
	')
}
let module_path = $path | path join 'bar.ts'

tg tag foo ($path | path join 'foo.tg.ts')
tg checkin --no-tokens $module_path | referent node

# The lockattr should exist.
let xattrs = xattr_list $module_path | where { |name| $name == 'user.tangram.lock' }
assert (not ($xattrs | is-empty)) 'the checkin should write the lockattr'

# The checkin should fail rather than write a lockfile.
let output = tg checkin --no-tokens --lock=file $module_path | complete
failure $output "the checkin should not write a lockfile for a file whose name is not a module's"
assert ($output.stderr | str contains "cannot write a lockfile for a file whose name is not a module's")
assert (not ($path | path join 'bar.ts.lock' | path exists)) 'the checkin should not write a lockfile'
assert (not ($path | path join 'bar.lock' | path exists)) 'the checkin should not write a lockfile'
