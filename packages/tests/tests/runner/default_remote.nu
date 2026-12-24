use ../../util/test.nu *

# Runner management defaults to the default remote when the server has one and to local otherwise.
let remote = server spawn --name remote
let local = server spawn --name local --config {
	remotes: {
		entries: {
			default: { url: $remote.url },
			staging: { url: $remote.url },
		}
	},
}
let runner = tg runner create | from json
assert equal (tg runner list --all | from json | get id) [$runner.data.id]
assert equal (tg runner list --local | from json) []
let runners = tg runner list -r=staging --all --columns id,location | from json
assert equal ($runners | get id) [$runner.data.id]
assert equal ($runners | get location) [remote:staging]
assert equal (tg runner list -r=staging --all --all-columns | from json | get location) [remote:staging]
let output = tg --no-quiet runner get --location remote:staging $runner.data.id | complete
success $output
assert equal ($output.stdout | from json | get id) $runner.data.id
assert equal $output.stderr ""
let raw = tg --no-quiet runner get --location remote:staging $runner.data.id --raw | complete
success $raw
assert equal $raw.stderr ""
assert equal ($raw.stdout | from json | get location) "remote:staging"
let token = tg token create --principal $runner.data.id | from json
assert ((tg token list --all --principal $runner.data.id | from json | get id) | any { $in == $token.data.id })
let listed = tg token list -r=staging --all --columns id,location --principal $runner.data.id | from json | where id == $token.data.id | first
tg token delete --location $listed.location $listed.id
assert not ((tg token list --all --principal $runner.data.id | from json | get id) | any { $in == $token.data.id })
let path = artifact { tangram.ts: 'export default () => "hello";' }
assert equal (tg build $path | from json) hello
tg runner delete $runner.data.id
assert equal (tg runner list | from json) []

# An explicitly local runner is managed locally.
let local_runner = tg runner create --local | from json
assert equal (tg runner list --local | from json | get id) [$local_runner.data.id]
assert equal (tg runner list | from json) []
tg runner delete --local $local_runner.data.id
assert equal (tg runner list --local | from json) []

# A server without a default remote manages runners locally.
let local = server spawn --name without-default --config {
	remotes: { entries: { staging: { url: $remote.url } } },
}
let runner = tg runner create | from json
assert equal (tg runner list | from json | get id) [$runner.data.id]
assert equal (tg runner list -r=staging | from json) []
tg runner delete $runner.data.id
