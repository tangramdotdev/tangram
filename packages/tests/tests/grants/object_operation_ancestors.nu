use ../../util/test.nu *

# Object operations can verify an ancestor path without a permission search.
let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
}
let root = tg --token $token put 'tg.directory({ "dir": tg.directory({ "file": tg.file("hinted") }) })' | referent node
let dir = tg --token $token object children $root | from json | first | referent node
let file = tg --token $token object children $dir | from json | first | referent node
let reference = $'($file)?ancestors[0]=($dir)'

# Use a different caller for each operation so a previous success cannot warm the cache.
for operation in [availability metadata touch] {
	let user = tg login --raw --name $operation | from json
	tg --token $token grant $user.user.id object_subtree $root | ignore
	tg --token $token index
	tg --token $user.token object get $root | ignore
	failure (tg --token $user.token object $operation $file | complete)
	success (tg --token $user.token object $operation $reference | complete)
}

# Forward the resolved path through both get endpoints and a file read.
let resolved = tg --token $token resolve $'($root)?get=dir/file' | str trim
for command in [[get] [object get] [read]] {
	let user = tg login --raw --name ($command | str join '-') | from json
	tg --token $token grant $user.user.id object_subtree $root | ignore
	tg --token $token index
	tg --token $user.token object get $root | ignore
	failure (tg --token $user.token ...$command $file | complete)
	success (tg --token $user.token ...$command $resolved | complete)
}
