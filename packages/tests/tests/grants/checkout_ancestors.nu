use ../../util/test.nu *

# Only the root has a direct grant. Reading it caches the directory, but not the file.
let token = random chars
let local = server spawn --config {
	authentication: { root: { token: $token }, users: { providers: { insecure: true } } }
	verification: { permissions: { initial: false, final: false } }
	vfs: false
}
let root = tg --token $token put 'tg.directory({ "dir": tg.directory({ "file": tg.file("hinted") }) })' | referent node
let dir = tg --token $token object children $root | from json | first | referent node
let file = tg --token $token object children $dir | from json | first | referent node

# Verify each checkout independently so one cannot warm the other's cache.
for mode in [internal external] {
	let reader = tg login --raw --name $mode | from json
	tg --token $token grant $reader.user.id object_subtree $root | ignore
	tg --token $token index
	tg --token $reader.token object get $root | ignore
	let path = mktemp --directory | path join file
	let args = if $mode == external { [--path $path] } else { [] }
	let denied = tg --token $reader.token checkout $file ...$args | complete
	failure $denied "The checkout should require a path to the file."
	let reference = $'($file)?ancestors[0]=($dir)'
	let output = tg --token $reader.token checkout $reference ...$args | str trim
	let checked_out = if $mode == external { $path } else { $output }
	assert equal (open --raw $checked_out) "hinted"
}
