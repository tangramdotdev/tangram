use ../../util/test.nu *

# A single allowed attempt cannot retry a concurrent retarget.
let local = server spawn --config {
	checkpoints: true
	verification: { permissions: { max_tag_read_attempts: 1 } }
}
let old = tg put 'tg.file("old")' | referent node
let new = tg put 'tg.file("new")' | referent node
tg tag put shared $old
tg index --database
let watch = checkpoint watch tag.get.read
let job = job spawn {
	let id = job id
	let output = tg tag get shared | complete
	$output | job send --tag $id 0
}
checkpoint wait $watch | ignore
tg tag put --force shared $new
tg index --database
checkpoint unwatch $watch

let output = job recv --tag $job --timeout 10sec
failure $output 'the read must stop after the configured number of attempts'
assert ($output.stderr | str contains 'exceeded the maximum number of tag read attempts')
assert equal (tg tag get shared | from json | get target.id) $new
