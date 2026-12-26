use ../../util/test.nu *

# Checkouts preserve dependency names across a restart without transferring access.
let root_token = random chars
let local = server spawn --config {
	verification: { permissions: { searches: { unnamed: true } } },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	vfs: false
}
let bob = tg --token $root_token login --raw --name bob | from json
let user = $bob.user.id
let library = tg --token $root_token put 'tg.file("library")' | referent node
let source = 'tg.file({"contents":"wrapper","dependencies":{"LIBRARY":{"node":LIBRARY}}})'
	| str replace --all LIBRARY $library
let wrapper = tg --token $root_token put $source | referent node
tg --token $root_token grant $user object_subtree $wrapper | ignore
tg --token $root_token index --database

# Recover the dependency referent directly from a checkout, as a wrapper consumer would.
let path = tg --token $root_token checkout $wrapper
let reference = xattr_read user.tangram.dependencies $path | from json | first
assert equal $reference $library
let local = server restart $local
let path = tg --token $root_token checkout $wrapper
let reference = xattr_read user.tangram.dependencies $path | from json | first
assert equal $reference $library
assert equal (tg --token $bob.token cat $reference) 'library'
let carol = tg login --raw --name carol | from json
failure (tg --token $carol.token cat $reference | complete)
