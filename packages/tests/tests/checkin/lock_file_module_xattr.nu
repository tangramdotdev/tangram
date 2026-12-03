use ../../util/test.nu *

# --lock=file writes a sibling lockfile for a file with a tag dependency that is a module by its module xattr, though not by its name.

let local = server spawn

let path = artifact {
	foo.tg.ts: ''
	bar.ts: (file --xattrs { "user.tangram.module": "typescript" } '
		import "foo"
	')
}
let module_path = $path | path join 'bar.ts'

tg tag foo ($path | path join 'foo.tg.ts')
tg checkin --no-tokens --lock=file $module_path | referent node

# The sibling lockfile should exist.
assert ($path | path join 'bar.lock' | path exists) 'the checkin should write the lockfile'

# The xattr should not exist.
let xattrs = xattr_list $module_path | where { |name| $name == 'user.tangram.lock' }
assert ($xattrs | is-empty) 'the checkin should not write the lockattr'
