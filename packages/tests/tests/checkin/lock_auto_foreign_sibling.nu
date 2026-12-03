use ../../util/test.nu *

# The default lock mode writes a lockattr for a file with a tag dependency whose sibling with the lock extension is not a Tangram lock, and leaves the sibling unchanged.

let local = server spawn

let path = artifact {
	foo.tg.ts: ''
	bar.tg.ts: '
		import "foo"
	'
	bar.tg.lock: 'version = 4'
}
let file_path = $path | path join 'bar.tg.ts'
let lockfile_path = $path | path join 'bar.tg.lock'
let contents = open --raw $lockfile_path

tg tag foo ($path | path join 'foo.tg.ts')

# Check in the file twice, so that the second checkin reads the lockattr that the first one wrote.
for _ in 1..2 {
	let output = tg checkin --no-tokens $file_path | complete
	success $output 'the checkin of a file beside a sibling that is not a Tangram lock should succeed'
}

# The xattr should exist.
let xattrs = xattr_list $file_path | where { |name| $name == 'user.tangram.lock' }
assert (not ($xattrs | is-empty)) 'the checkin should write the lockattr'

# The sibling should be unchanged.
assert equal (open --raw $lockfile_path) $contents 'the checkin should leave the sibling unchanged'
