use ../../util/test.nu *

# Retargeting during a read must give the reader the replacement and its permissions together.
for method in [get list] {
	let root = random chars
	let local = server spawn --name local --config {
		authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
		checkpoints: true
	}
	let alice = tg login --raw --name alice | from json
	let bob = tg login --raw --name bob | from json
	let old = tg --token $alice.token put 'tg.file("old")' | referent node
	let new = tg --token $alice.token put 'tg.file("new")' | referent node
	let stable = tg --token $alice.token put 'tg.file("stable")' | referent node
	tg --token $alice.token tag put shared $old
	tg --token $alice.token tag put stable $stable
	tg --token $alice.token grant $bob.user.id read stable | ignore
	tg --token $alice.token grant $bob.user.id read shared | ignore
	tg --token $root index --database

	# Pause get after the database read and list after verifying the original target.
	let checkpoint = if $method == get { 'tag.get.read' } else { 'tag.target.verified' }
	let watch = checkpoint watch $checkpoint --token $root
	let job = job spawn {
		let id = job id
		let args = if $method == get { [tag get shared] } else { [list --no-groups] }
		let output = tg --token $bob.token ...$args | complete
		$output | job send --tag $id 0
	}
	checkpoint wait $watch | ignore
	tg --token $alice.token tag put --force shared $new
	tg --token $root index --database
	checkpoint unwatch $watch

	let output = job recv --tag $job --timeout 10sec
	success $output
	let value = $output.stdout | from json
	let target = if $method == get { $value.target.id } else { $value | where specifier == shared | get 0.target }
	assert equal $target $new
	if $method == list {
		assert equal ($value | where specifier == stable | get 0.target) $stable
		success (tg --token $bob.token object get $stable | complete)
	} else {
		failure (tg --token $bob.token object get $stable | complete) 'getting shared must not expose the unlisted target'
	}
	success (tg --token $bob.token object get $new | complete)
	failure (tg --token $bob.token object get $old | complete) 'the stale target must remain private'
	server stop $local
}
