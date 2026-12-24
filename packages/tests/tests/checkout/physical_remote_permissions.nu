use ../../util/test.nu *

# A physical checkout and checkin does not grant a separate server access.
let token = random chars
let remote = server spawn --name remote --config { authentication: { root: { token: $token }, users: true } }
let local = server spawn --name local --config {
	vfs: false,
	remotes: { entries: { default: { token: $token, url: $remote.url } } }
}

let file = tg put --remote 'tg.file("hello")'
let reference = tg checkin (tg checkout $file)

let reader = server spawn --name reader --config { remotes: { entries: { default: { url: $remote.url } } } }
failure (tg read $reference | complete)
