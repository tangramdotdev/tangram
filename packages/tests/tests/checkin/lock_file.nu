use ../../util/test.nu *

# --lock=file writes a sibling lockfile for a file with a tag dependency.

let local = server spawn

let path = artifact {
	foo.tg.ts: ''
	bar.tg.ts: '
		import "foo"
	'
}

tg tag foo ($path | path join 'foo.tg.ts')
tg checkin --no-tokens --lock=file ($path | path join 'bar.tg.ts') | referent node

# The sibling lockfile should exist.
let lockfile_path = $path | path join 'bar.tg.ts.lock'
assert ($lockfile_path | path exists)

# The xattr should not exist.
let xattrs = xattr_list ($path | path join 'bar.tg.ts') | where { |name| $name == 'user.tangram.lock' }
assert ($xattrs | is-empty)
