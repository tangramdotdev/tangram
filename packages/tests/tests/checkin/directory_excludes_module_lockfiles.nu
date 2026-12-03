use ../../util/test.nu *

# Checking in a directory excludes the lockfiles of its modules, so the artifact is the same as that of the directory without them.

let local = server spawn

let path = artifact {
	without: {
		foo.tg.ts: ''
		bar.tgi.ts: ''
	}
	with: {
		foo.tg.ts: ''
		foo.tg.ts.lock: '{"nodes":[]}'
		bar.tgi.ts: ''
		bar.tgi.ts.lock: '{"nodes":[]}'
	}
}

let expected = tg checkin --no-tokens ($path | path join without) | referent node
let id = tg checkin --no-tokens ($path | path join with) | referent node
assert equal $id $expected 'the checkin should exclude the lockfiles of the modules'
