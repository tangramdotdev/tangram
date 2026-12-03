use ../../util/test.nu *

# --lock=file does not replace a sibling with the lock extension that is not a Tangram lock.

let local = server spawn

let path = artifact {
	foo.tg.ts: ''
	bar.tg.ts: '
		import "foo"
	'
	bar.tg.lock: 'version = 4'
}
let lockfile_path = $path | path join 'bar.tg.lock'
let contents = open --raw $lockfile_path

tg tag foo ($path | path join 'foo.tg.ts')

# The checkin should fail rather than replace the sibling.
let output = tg checkin --no-tokens --lock=file ($path | path join 'bar.tg.ts') | complete
failure $output 'the checkin should not replace a sibling that is not a Tangram lock'
assert ($output.stderr | str contains 'the lockfile path has a file that is not a lock')

# The sibling should be unchanged.
assert equal (open --raw $lockfile_path) $contents 'the checkin should leave the sibling unchanged'
