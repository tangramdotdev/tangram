use ../../util/test.nu *

# The ID of a process must come from its data.
let local = server spawn
let object = tg put 'tg.file("example")' | referent node
for result in [
	(tg put --id $object --kind process "{}" | complete)
	(tg put --bytes --kind process "{}" | complete)
] {
	failure $result
	assert ($result.stderr | str contains "--kind process cannot be used with --id or --bytes")
}
