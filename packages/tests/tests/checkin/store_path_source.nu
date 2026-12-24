use ../../util/test.nu *

# Store subpaths retain their root without transferring access to other users.

let root_token = random chars
let local = server spawn --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	remotes: { entries: {} }
	vfs: false
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let eve = tg login --raw --name eve | from json
let directory = tg --token $alice.token put 'tg.directory({
	"artifact_link": tg.symlink({ "artifact": tg.directory({ "program": tg.file("contents") }) }),
	"artifact_path_link": tg.symlink({
		"artifact": tg.directory({ "bin": tg.directory({ "program": tg.file("contents") }) }),
		"path": "bin"
	}),
	"bin": tg.directory({ "program": tg.file("contents") }),
	"cycle": tg.symlink({ "path": "cycle" }),
	"external": tg.symlink({ "path": "../outside" }),
	"final_link": tg.symlink({ "path": "artifact_link/program" }),
	"link": tg.symlink({ "path": "bin" })
})' | referent node
tg --token $root_token grant $bob.user.id object_subtree $directory
tg --token $root_token index

# Canonicalize physical parents before resolving each artifact.
let root = tg --token $alice.token checkout $directory
let alias = mktemp --directory
ln -s $root ($alias | path join root)
ln -s $root $'($root).tg.ts'
mut resolved = ''
for case in [
	{ input: $'($root)/bin/program', path: 'bin/program' },
	{ input: $'($root)/bin/../bin/program', path: 'bin/program' },
	{ input: $'($root)/link/program', path: 'bin/program' },
	{ input: $'($alias)/root/bin/program', path: 'bin/program' },
	{ input: $'($root)/final_link', path: 'final_link' },
] {
	let output = tg --token $bob.token checkin --raw $case.input | from json
	let artifact = $output.artifact
	assert equal $output.source { kind: store, id: $directory, path: $case.path }

	for id in [$artifact $directory] {
		failure (tg --token $eve.token get --depth=inf $id | complete)
	}
	if $resolved != '' {
		assert equal $artifact $resolved
	}
	$resolved = $artifact
}

# The root itself has no relative path.
for path in [$root $'($root).tg.ts'] {
	let output = tg --token $bob.token checkin --raw $path | from json
	assert equal $output.artifact $directory
	assert equal $output.source { kind: store, id: $directory }
	failure (tg --token $eve.token get --depth=inf $output.artifact | complete)
}

# Following an intermediate artifact symlink changes the containing root.
let target = tg --token $root_token put 'tg.directory({ "program": tg.file("contents") })' | referent node
let target_parent = tg --token $root_token put 'tg.directory({ "bin": tg.directory({ "program": tg.file("contents") }) })' | referent node
for case in [
	{ input: 'artifact_link/program', id: $target, path: 'program' },
	{ input: 'artifact_path_link/program', id: $target_parent, path: 'bin/program' },
] {
	let output = tg --token $alice.token checkin --raw $'($root)/($case.input)' | from json
	assert equal $output.artifact $resolved
	assert equal $output.source { kind: store, id: $case.id, path: $case.path }
}

# Check the canonical root and reject unresolved paths.
success (tg --token $alice.token checkin $'($root)/bin/program' | complete)
success (tg --token $bob.token checkin $'($root)/../($directory)/bin/program' | complete)
failure (tg --token $bob.token checkin $'($root)/missing/program' | complete)
failure (tg --token $bob.token checkin $'($root)/external/program' | complete)
failure (tg --token $bob.token checkin $'($root)/cycle/program' | complete)
failure (tg --token $bob.token checkin $'($root)/cycle' | complete)
