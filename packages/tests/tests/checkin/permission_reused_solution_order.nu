use ../../util/test.nu *

# A trusted referrer gives the caller access to the dependency regardless of traversal order.

let remote = server spawn --name remote --config {
	remotes: { entries: {} }
}

# Create a dependency with 1,025 entries, one more than fit in a directory leaf, so that it is a branch directory.
let entries = 0..<1_025 | each { |i| { name: ($i | into string), contents: 'dependency' } } | transpose --header-row --as-record
let dependency_path = artifact $entries
let dependency = tg --url $remote.url checkin --no-lock --root $dependency_path | referent node
tg --url $remote.url tag -p dependency/1.0.0 $dependency

let root_token = random chars
let local = server spawn --name local --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	remotes: {
		entries: {
			a: { url: $remote.url }
			z: { trusted: true, url: $remote.url }
		}
	}
}
let eve = tg --url $local.url login --raw --name eve | from json
tg --url $local.url --token $root_token remote put --principal $eve.user.id z $remote.url --trusted
tg --url $local.url --token $root_token remote put --principal $eve.user.id a $remote.url

let untrusted_first = artifact {
	a.tg.ts: 'import "dependency/^1?location=remote:a";'
	b.tg.ts: 'import "dependency/^1?location=remote:z";'
}
let reference = tg --url $local.url --token $eve.token checkin --no-lock --root $untrusted_first
tg --url $local.url --token $root_token get --depth=inf $reference | ignore
success (tg --url $local.url --token $eve.token get --local --depth=inf $reference | complete) "the later trusted referrer should give the caller access to the dependency"

let trusted_first = artifact {
	a.tg.ts: 'import "dependency/^1?location=remote:z";'
	b.tg.ts: 'import "dependency/^1?location=remote:a";'
}
let reference = tg --url $local.url --token $eve.token checkin --no-lock --root $trusted_first
tg --url $local.url --token $root_token get --depth=inf $reference | ignore
success (tg --url $local.url --token $eve.token get --local --depth=inf $reference | complete) "the earlier trusted referrer should give the caller access to the dependency"
