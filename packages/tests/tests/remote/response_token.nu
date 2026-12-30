use ../../util/test.nu *

# Logging in and out invalidates responses for the previous identity.
let remote = server spawn --name remote --config { authentication: { users: { providers: { insecure: true } } } }
let alice = tg --url $remote.url login --raw --name alice | from json
let blob = tg --url $remote.url --token $alice.token put 'tg.blob("hello")' | referent node
tg --url $remote.url --token $alice.token tag put --public alice/example $blob
let local = server spawn --name local --config {
	remotes: { entries: { default: { url: $remote.url } } }
}

# Cache the public tag before logging in.
tg get --remote alice/example | ignore
success (tg get --remote --cached --no-ttl alice/example | complete)
tg login --remote --name alice | ignore
failure (tg get --remote --cached --no-ttl alice/example | complete)

# An omitted token on restart preserves the saved login and its responses.
tg get --remote alice/example | ignore
let local = server restart $local
success (tg get --remote --cached --no-ttl alice/example | complete)
tg logout --remote
failure (tg get --remote --cached --no-ttl alice/example | complete)
