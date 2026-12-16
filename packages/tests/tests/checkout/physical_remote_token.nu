use ../../util/test.nu *

# A reference should still let another server read a private file after a physical checkout and checkin.
let token = random chars
let remote = server spawn --name remote --config { authentication: { root: { token: $token }, users: true } }
let local = server spawn --name local --config {
	vfs: false,
	remotes: { default: { token: $token, url: $remote.url } }
}

let file = tg put --remote 'tg.file("hello")'
let reference = tg checkin (tg checkout $file)

let reader = server spawn --name reader --config { remotes: { default: { url: $remote.url } } }
tg read $reference
