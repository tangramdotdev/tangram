use ../../util/test.nu *

# Cache a combined child grant only for the pair of process tokens that produced it.
let root = random chars
let remote = server spawn --name remote --config {
	authentication: { root: { token: $root }, users: { providers: { insecure: true } } }
}
let reader = tg login --verbose --name reader | from json
let path = artifact {
	tangram.ts: '
		export function child() { return "child"; }
		export default async function () {
			await tg.build(child);
			return tg.directory({});
		}
	'
}
let parent = tg --token $root build --detach --no-tokens $path | referent node
tg --token $root wait $parent
let socket = $remote.url | str replace 'http+unix://' '' | url decode | path expand
let tokens = [output command] | each {|field|
	let user = tg login --verbose --name $field | from json
	tg --token $root grant $user.user.id process_subtree $parent | ignore
	tg --token $root grant $user.user.id $'process_subtree_($field)_objects' $parent | ignore
	tg --token $root index --database
	let data = http get --unix-socket $socket --headers { Authorization: $'Bearer ($user.token)' } $'http://localhost/processes/($parent)?metadata=true'
	$data.tokens.local.0
}

let local = server spawn --name local --config {
	remotes: { default: { token: $reader.token, url: $remote.url } }
}
let first = $'($parent)?tokens[remote][0]=($tokens.0)'
let both = $'($first)&tokens[remote][1]=($tokens.1)'
tg process get --remote $first
tg process get --remote $both
tg index
server stop $remote

def permissions [reference] {
	let data = tg process get --json --tokens $reference | from json
	let child = $data.children.0.process
	let grants = $child | referent tokens remote | each {|token| $token | token body }
	$grants | where resource == ($child | referent node) | get permissions | flatten | sort
}
assert equal (permissions $both) [process_subtree process_subtree_command_objects process_subtree_output_objects]
assert equal (permissions $first) [process_subtree process_subtree_output_objects]
