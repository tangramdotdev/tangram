use ../../util/test.nu *

# Checking in a module whose sibling with the lock extension is not a Tangram lock fails and leaves the sibling unchanged, because that path is the module's lockfile.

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

let output = tg checkin --no-tokens ($path | path join 'bar.tg.ts') | complete
failure $output 'the checkin of a module with an invalid lockfile should fail'
assert ($output.stderr | str contains 'failed to deserialize the lock')
assert equal (open --raw $lockfile_path) $contents 'the failed checkin should leave the lockfile unchanged'
