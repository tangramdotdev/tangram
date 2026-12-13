use ../../util/test.nu *
use ../../util/stripe.nu *

# Even with anonymous ownership, a server with billing checks the account. An anonymous client may not create a sandbox because the anonymous principal has no billing account.

let stripe = spawn_stripe
let local = server spawn --config {
	authentication: { anonymous_ownership: true, users: { providers: { insecure: true } } },
	billing: { stripe: { secret_key: 'sk_test_mock', url: $stripe.url, webhook_secret: 'whsec_mock' } },
}

# Run a command as an anonymous client.
let config = mktemp
{} | to json | save -f $config
let anonymous = {|command| with-env { TANGRAM_CONFIG: $config } { do $command | complete } }

let output = do $anonymous { tg sandbox create --no-tokens --no-network }
failure $output 'an anonymous client should not create a sandbox on a server with billing'
assert ($output.stderr | str contains 'does not have a billing account') 'the refusal should be the billing error'
stop_stripe $stripe
