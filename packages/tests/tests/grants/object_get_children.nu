use ../../util/test.nu *

# A subtree read warms each level of the directory for the caller alone.

let root_token = random chars
let local = server spawn --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
}
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
let directory = tg --token $alice.token put 'tg.directory({ "nested": tg.directory({ "a": tg.file("hello"), "b": tg.file("hello") }) })' | referent node
tg --token $alice.token index

let child = tg --token $alice.token object children $directory | from json | first | referent node
tg --token $alice.token grant $bob.user.id object_node $directory
tg --token $root_token index --database
success (tg --token $bob.token object get $directory | complete)
failure (tg --token $bob.token object get $child | complete)
tg --token $alice.token grant $bob.user.id object_subtree $directory
tg --token $root_token index --database
success (tg --token $bob.token object get $directory | complete)
success (tg --token $bob.token object get $child | complete)
success (tg --token $bob.token get $directory --depth inf | complete)

# A wide directory also loads successfully.
let entries = 0..127 | each { |i|
	let n = $i | into string
	['"' $n '": tg.file("' $n '")'] | str join
} | str join ', '
let directory = tg --token $alice.token put (['tg.directory({' $entries '})'] | str join) | referent node
tg --token $alice.token index
success (tg --token $alice.token get --depth inf $directory | complete)
