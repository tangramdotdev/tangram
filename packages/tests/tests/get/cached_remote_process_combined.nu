use ../../util/test.nu *

# Each process token recovers its own child tokens, whether fetched separately or together.
def permissions [server, reference, --local] {
	let flags = if $local { [--local] } else { [] }
	let data = tg --url $server.url process get ...$flags --json --tokens $reference | from json
	let child = $data.children.0.process
	let tokens = $child | referent tokens remote | each {|token| $token | token body }
	$tokens | where resource == ($child | referent node) | get permissions | flatten | uniq | sort
}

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

let config = { remotes: { default: { token: $reader.token, url: $remote.url } } }
let first = $'($parent)?tokens[remote][0]=($tokens.0)'
let second = $'($parent)?tokens[remote][0]=($tokens.1)'
let both = $'($first)&tokens[remote][1]=($tokens.1)'

let separate = server spawn --name separate --config $config
tg process get --remote $first
tg index
assert equal (permissions --local $separate $both) [process_subtree process_subtree_output_objects]
tg process get --remote $second
tg index

let together = server spawn --name together --config $config
tg process get --remote $both
tg index
server stop $remote

for server in [$separate $together] {
	assert equal (permissions $server $both) [process_subtree process_subtree_command_objects process_subtree_output_objects]
	assert equal (permissions $server $first) [process_subtree process_subtree_output_objects]
	assert equal (permissions $server $second) [process_subtree process_subtree_command_objects]
	assert equal (permissions --local $server $both) (permissions $server $both)
}
