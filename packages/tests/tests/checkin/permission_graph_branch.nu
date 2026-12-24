use ../../util/test.nu *

# A trusted remote lets the caller read the dependency after checkin.

let root_token = random chars
let remote = server spawn --name remote --config { remotes: { entries: {} } }

# Create a package with 2,000 files that is in a cycle with another package, so that its graph is split into leaves and a branch.
let files = 0..<2_000 | each { |i| { name: $'file_($i | into string | fill --alignment right --character "0" --width 4).txt', contents: $'File ($i)' } } | transpose --header-row --as-record
let dependency_path = artifact {
	a: ($files | merge {
		tangram.ts: '
			import b from "b" with { source: "../b" };
			export default b;
		'
	})
	b: {
		tangram.ts: '
			import a from "a" with { source: "../a" };
			export default a;
		'
	}
}
let dependency = tg --url $remote.url checkin --no-lock ($dependency_path | path join a) | referent node
tg --url $remote.url index

# The dependency is a pointer into a branched graph.
let object = tg --url $remote.url object get $dependency
let graph = $object | parse --regex '(?<graph>gph_[0-9a-z]+)' | get graph | first
let graph_object = tg --url $remote.url object get $graph
assert ($graph_object | str contains '"children"') 'the dependency graph must be a branch'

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

# An untrusted remote does not let the caller access the dependency.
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
