use ../../util/test.nu *

let root_token = random chars
let local = server spawn --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	verification: { permissions: { initial: false, final: false } },
}
let bob = tg login --verbose --name bob | from json
let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
let child = tg --token $root_token put 'tg.file("private")' | referent node
let parent = tg --token $root_token put ('tg.directory({ "value": CHILD })' | str replace CHILD $child) | referent node
let object = {
	id: $parent,
	data: { kind: directory, value: { entries: { value: $child } } },
	children: [$child],
}

# Optional subtree authorization must not prevent storing the supplied parent node.
let output = http post --max-time 10sec --content-type application/json --headers { Authorization: $'Bearer ($bob.token)' } --unix-socket $socket http://localhost/objects/batch ({ objects: [$object] } | to json --raw) | from json
success (tg --token $bob.token get --depth 1 $output.objects.0 | complete) 'Bob should be able to read the parent node'
failure (tg --token $bob.token get $child | complete) 'storing the parent must not authorize its private child'
