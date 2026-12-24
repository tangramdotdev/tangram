use ../../util/test.nu *

# A trusted remote lets the caller read the dependency after checkin.

let root_token = random chars
let remote = server spawn --name remote --config { remotes: { entries: {} } }
let dependency_path = artifact { value: remote }
let dependency = tg --url $remote.url checkin --no-lock --root $dependency_path | referent node
tg --url $remote.url index
let remote_metadata = tg --url $remote.url metadata $dependency | from json
assert ($remote_metadata.subtree.count > 1) "the remote fixture should have subtree permission"

def dependency_file [dependency: string, contents: string] {
	let dependencies = [$dependency] | to json
	let directory = artifact {
		input: (file --xattrs { "user.tangram.dependencies": $dependencies } $contents)
	}
	$directory | path join input
}

# A trusted remote lets the caller access the dependency.
let remote_trusted = server spawn --name remote-trusted --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	remotes: { entries: { default: { trusted: true, url: $remote.url } } }
}
let eve = tg --url $remote_trusted.url login --raw --name eve | from json
tg --url $remote_trusted.url --token $root_token remote put --principal $eve.user.id default $remote.url --trusted
let path = dependency_file $dependency trusted
let reference = tg --url $remote_trusted.url --token $eve.token checkin --no-lock --root $path

# Store the dependency locally, then read it as the user who checked in the file.
tg --url $remote_trusted.url --token $root_token get --depth=inf $reference | ignore
success (tg --url $remote_trusted.url --token $eve.token get --local --depth=inf $reference | complete) "a trusted remote should give the caller access to the dependency"

# An untrusted remote can provide the dependency bytes, but the reference does not grant the dependency.
let remote_untrusted = server spawn --name remote-untrusted --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
	remotes: { entries: { default: { url: $remote.url } } }
}
let eve = tg --url $remote_untrusted.url login --raw --name eve | from json
tg --url $remote_untrusted.url --token $root_token remote put --principal $eve.user.id default $remote.url
let path = dependency_file $dependency untrusted
let reference = tg --url $remote_untrusted.url --token $eve.token checkin --no-lock --root $path

# Store the dependency locally, then read it as the user who checked in the file.
tg --url $remote_untrusted.url --token $root_token get --depth=inf $reference | ignore
success (tg --url $remote_untrusted.url --token $eve.token get --local $reference | complete) "an untrusted remote should give the caller access to the checked in file"
failure (tg --url $remote_untrusted.url --token $eve.token get --local --depth=inf $reference | complete) "an untrusted remote should not give the caller access to the dependency"
