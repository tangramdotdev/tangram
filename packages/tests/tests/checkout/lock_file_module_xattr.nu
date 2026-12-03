use ../../util/test.nu *

# --lock=file writes a sibling lockfile for a checkout of a module with a tag dependency to a path whose name is not a module's, because the checkout writes its module xattr.

let tmp = mktemp --directory

let local = server spawn

let source = artifact {
	foo.tg.ts: ''
	bar.tg.ts: '
		import "foo"
	'
}
tg tag foo ($source | path join 'foo.tg.ts')
let id = tg checkin --no-tokens ($source | path join 'bar.tg.ts') | referent node

let path = $tmp | path join "checkout"
tg checkout --lock=file --dependencies=false $id --path $path

# The sibling lockfile should exist.
assert ($tmp | path join "checkout.lock" | path exists) 'the checkout should write the lockfile'

# The lockattr should not exist.
let xattrs = xattr_list $path | where { |name| $name == 'user.tangram.lock' }
assert ($xattrs | is-empty) 'the checkout should not write the lockattr'
