use ../../util/test.nu *
use ../../util/stripe.nu *

# Anonymous clients can put tags individually and in batches when anonymous ownership is enabled, independently of billing.

let stripe = spawn_stripe
let config = mktemp
{} | to json | save -f $config
for enabled in [false true] {
	let root = random chars
	let settings = { authentication: { anonymous_ownership: $enabled, root: { token: $root }, users: { providers: { insecure: true } } } }
	let settings = if $enabled {
		$settings | insert billing { stripe: { secret_key: 'sk_test_mock', url: $stripe.url, webhook_secret: 'whsec_mock' } }
	} else {
		$settings
	}
	let local = server spawn --name $"server-($enabled)" --config $settings
	with-env { TANGRAM_CONFIG: $config } {
		assert equal (tg --url $local.url whoami) anonymous
		let target = tg --url $local.url put --no-tokens 'tg.file("target")' | referent node
		let put = tg --url $local.url tag put -p example/builds/first $target | complete
		let body = { parents: true, tags: [{ specifier: batch/first, target: { id: $target, kind: object } }] }
		let socket = $local.url | str replace 'http+unix://' '' | url decode | path expand
		let status = (
			$body | to json --raw
			| http post --allow-errors --headers { 'Content-Type': 'application/json' } --unix-socket $socket 'http://localhost/tags/batch'
			| metadata | get http_response.status
		)
		if not $enabled {
			failure $put "anonymous ownership is disabled"
			assert ($put.stderr | str contains 'unauthorized')
			assert ($status >= 400) "anonymous ownership is disabled for batches too"
		} else {
			success $put "an anonymous tag put should succeed"
			assert equal $status 200
			tg --url $local.url --token $root index
			assert equal (tg --url $local.url tag get batch/first | from json | get target.id) $target

			# The public can update the tag and add siblings under the newly created groups.
			let replacement = tg --url $local.url put --no-tokens 'tg.file("replacement")' | referent node
			tg --url $local.url tag put --force --public example/builds/first $replacement
			tg --url $local.url tag put example/builds/second $target
			tg --url $local.url tag put example/other $target
			assert equal (tg --url $local.url tag get example/builds/first | from json | get target.id) $replacement
			tg --url $local.url tag delete batch/first
		}
	}
}
stop_stripe $stripe
