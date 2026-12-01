use ../../util/test.nu *

# whoami prints the principal, which is root on a server without authentication, the user when logged in, and anonymous after logout.

let open = server spawn --name open
assert equal (tg whoami) 'root' "whoami should print root on a server without authentication"

let local_default = server spawn --config { authentication: { users: { providers: { insecure: true } } }, verification: { permissions: { initial: false, final: false } } }

let alice = tg login --verbose --name alice | from json
assert equal (tg whoami) $alice.user.id "whoami should print the logged-in user"
assert equal (tg user whoami) $alice.user.id "user whoami should print the logged-in user"

# A client is anonymous after it logs out, and so is its revoked token.
tg logout
assert equal (tg whoami) 'anonymous' "whoami should print anonymous after logout"
assert equal (tg --token $alice.token whoami) 'anonymous' "the revoked token should be anonymous"

# A named-remote login persists its token for subsequent commands at that location.
let remote = server spawn --config { authentication: { users: { providers: { insecure: true } } }, verification: { permissions: { initial: false, final: false } } }
let local = server spawn --config {
	remotes: { staging: { url: $remote.url } }
}

let bob = tg login -r=staging --name bob | from json
let staging = tg remote get staging | from json
assert (($staging | get --optional token) == null) "remote get should not return the saved token"

assert equal (tg whoami -r=staging) $bob.id "whoami -r=staging should print the remote user"
assert equal (tg whoami --local) 'root' "whoami --local should print the local principal rather than the remote user"
