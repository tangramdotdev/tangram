use ../../util/test.nu *

# Only a named search can establish Bob's inherited permission to read the tag.
for named in [false true] {
	let token = random chars
	let server = server spawn --config {
		authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
		verification: { permissions: { searches: { named: $named, unnamed: false } } }
	}
	let bob = tg login --raw --name bob | from json
	let eve = tg login --raw --name eve | from json
	let root = tg --token $token put 'tg.directory({ "file": tg.file("hello") })' | referent node
	tg --token $token group create team | ignore
	tg --token $token tag put team/lib $root
	tg --token $token grant $bob.user.id read team | ignore
	tg --token $token index
	let tag = tg --token $token tag get team/lib | from json

	# Supply the tag ID without first reading the tag as Bob or Eve.
	let reference = $'($root)?ancestors[0]=($tag.id)'
	failure (tg --token $eve.token object get $reference | complete)
	failure (tg --token $bob.token object get $root | complete)
	let output = tg --token $bob.token object get $reference | complete
	if $named {
		success $output
	} else {
		failure $output
	}
	server stop $server
}
