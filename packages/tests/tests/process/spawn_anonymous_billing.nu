use ../../util/test.nu *
use ../../util/stripe.nu *

# Even with anonymous ownership, a server with billing checks the account. An anonymous client gets a cache hit on a public process but may not create a process.

let stripe = spawn_stripe
let root = random chars
let local = server spawn --config {
	authentication: { anonymous_ownership: true, root: { token: $root }, users: { providers: { insecure: true } } },
	billing: { stripe: { secret_key: 'sk_test_mock', url: $stripe.url, webhook_secret: 'whsec_mock' } },
}

# Run a command as an anonymous client.
let config = mktemp
{} | to json | save -f $config
let anonymous = {|command| with-env { TANGRAM_CONFIG: $config } { do $command | complete } }

# Root builds a public process.
let public_path = artifact { tangram.ts: 'export default function () { return "public"; }' }
let public = tg --token $root build --detach --verbose --public $public_path | from json
tg --token $root wait $public.process | ignore
tg --token $root index

# An anonymous cache-only build of the public command gets the public process.
let output = do $anonymous { tg build --cached $public_path }
success $output "an anonymous cache-only build of a public process should succeed"
snapshot ($output.stdout | str trim) '"public"'

# An anonymous build that would create a process is refused because the anonymous principal has no billing account.
let path = artifact { tangram.ts: 'export default function () { return "hello"; }' }
let output = do $anonymous { tg build $path }
failure $output "an anonymous build that creates a process should be refused"
assert ($output.stderr | str contains 'does not have a billing account') "the refusal should be the billing error"
stop_stripe $stripe
