use ../../util/test.nu *

# An operation on a named node that the caller can see but may not act on is unauthorized, and one on a named node that the caller cannot see fails as if the node did not exist.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } },
	billing: { stripe: { secret_key: 'sk_test_mock', url: 'http://localhost:1', webhook_secret: 'whsec_mock' } },
	usage: true,
}
let alice = tg login --raw --name alice | from json
let bob = tg login --raw --name bob | from json
let eve = tg login --raw --name eve | from json

# Alice creates the nodes, which Bob can read and Eve cannot see.
let path = artifact 'contents'
let group = tg --token $alice.token group create team | from json | get id
let organization = tg --token $alice.token organization create acme | from json | get id
"value" | tg --token $alice.token secret create team/key | ignore
tg --token $alice.token tag team/item $path
tg --token $alice.token grant $bob.user.id read team
tg --token $alice.token grant $bob.user.id read acme
tg --token $alice.token index

let commands = [
	[command, names];
	[{|name| [group delete $name] }, [team $group ghost]]
	[{|name| [group members add $name $bob.user.id] }, [team $group ghost]]
	[{|name| [group members remove $name $alice.user.id] }, [team $group ghost]]
	[{|name| [organization delete $name] }, [acme $organization ghost]]
	[{|name| [organization members add $name $bob.user.id] }, [acme $organization ghost]]
	[{|name| [organization members remove $name $alice.user.id] }, [acme $organization ghost]]
	[{|name| [organization usage $name] }, [acme $organization ghost]]
	[{|name| [organization billing manage $name] }, [acme $organization ghost]]
	[{|name| [grant $eve.user.id read $name] }, [team $group ghost]]
	[{|name| [revoke $bob.user.id read $name] }, [team $group ghost]]
	[{|name| [grant list --resource $name] }, [team $group ghost]]
	[{|name| [secret write $name] }, [team/key ghost/key]]
	[{|name| [secret delete $name] }, [team/key ghost/key]]
	[{|name| [tag delete $name] }, [team/item team/ghost]]
	[{|name| [tag delete --recursive $name] }, [team/item team/ghost]]
	[{|name| [tag delete --recursive $name] }, ['team/*' 'ghost/*']]
]
for row in $commands {
	let missing = $row.names | last
	let run = {|token, name|
		let output = with-env { BROWSER: 'false' } { "other" | tg --token $token ...(do $row.command $name) | complete }
		$output | update stderr { str replace --all $name NAME }
	}
	let expected = do $run $eve.token $missing
	let title = do $row.command NAME | str join ' '
	failure $expected $"($title) should fail for a missing node"
	assert not ($expected.stderr | str contains 'unauthorized') $"($title) should not be unauthorized for a missing node"
	for name in ($row.names | drop 1) {
		let output = do $run $bob.token $name
		failure $output $"($title) should fail without permission"
		assert ($output.stderr | str contains '403 Forbidden') $"($title) should be forbidden for a visible node: ($output.stderr)"
		assert ($output.stderr | str contains 'unauthorized') $"($title) should be unauthorized for a visible node: ($output.stderr)"

		let output = do $run $eve.token $name
		assert equal $output $expected $"($title) should not reveal whether the node exists"
	}
}

success (tg --token $alice.token tag get team/item | complete) "the tag should not be deleted"

# A recursive delete that matches a tag that the caller cannot see and one that the caller may delete deletes only the latter.
tg --token $eve.token tag -p mine/item $path
tg --token $eve.token index
let output = tg --token $eve.token tag delete --recursive '*' | from json
assert equal $output.deleted.specifier [mine/item]
success (tg --token $alice.token tag get team/item | complete) "the tag should not be deleted"
