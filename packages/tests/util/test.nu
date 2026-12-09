# Shared helpers for CLI tests. This module must not import the test runner.

use ../../macos/scripts/identifiers.nu

export use std/assert

const repository_path = path self '../../../'
const supervisors_name = 'supervisors'
export const vfs_cleanup_marker_name = '.tangram_test_vfs_cleanup'

export def foundationdb_cluster_description [] {
	if $nu.os-info.name == 'linux' { 'local:local@127.0.0.1:4500' } else { 'docker:docker@127.0.0.1:4500' }
}

# Determine whether systemd is running, which it is on Linux when `/run/systemd/system` is a directory.
export def systemd_running [] {
	$nu.os-info.name == 'linux' and (('/run/systemd/system' | path type) == 'dir')
}

# Determine whether OpenRC is running, which it is on Linux when `/run/openrc/softlevel` exists.
export def openrc_running [] {
	$nu.os-info.name == 'linux' and ('/run/openrc/softlevel' | path exists)
}

# Get a service manager that is not running on this system, or skip the test.
export def manager_not_running [] {
	if not (systemd_running) {
		return 'systemd'
	}
	if not (openrc_running) {
		return 'openrc'
	}
	skip_test 'this test requires a system on which systemd or OpenRC is not running'
}

export def container_cgroup_parent [controllers: list<string>] {
	let current = ^awk -F: '$1 == "0" { print $3 }' /proc/self/cgroup | str trim
	let current = $'/sys/fs/cgroup($current)'
	for parent in [$current ($current | path dirname)] {
		let path = $parent | path join cgroup.subtree_control
		if not ($path | path exists) { continue }
		let enabled = open --raw $path | str trim | split row ' '
		if ($controllers | all { $in in $enabled }) {
			let writable = ^sh -c 'test -w "$1" && test -w "$1/cgroup.procs"' _ $parent | complete
			if $writable.exit_code == 0 { return $parent }
		}
	}
	skip_test $'this test requires a delegated cgroup parent with ($controllers | str join ", ") enabled'
}

export def container_id_maps [
	--root # Get the ID maps for a server that runs as root.
] {
	if $root or (id -u | into int) == 0 {
		return {
			gid_map: { count: 65_536, host: 100_000 },
			uid_map: { count: 65_536, host: 100_000 },
		}
	}
	if not ('/etc/subuid' | path exists) or not ('/etc/subgid' | path exists) {
		skip_test 'this test requires subordinate uid and gid ranges'
	}
	let user = id -un | str trim
	let uid_ranges = open --raw /etc/subuid | lines | parse '{name}:{host}:{count}' | where name == $user
	let gid_ranges = open --raw /etc/subgid | lines | parse '{name}:{host}:{count}' | where name == $user
	if ($uid_ranges | is-empty) or ($gid_ranges | is-empty) {
		skip_test 'this test requires subordinate uid and gid ranges'
	}
	let uid_helpers = which newuidmap
	let gid_helpers = which newgidmap
	if ($uid_helpers | is-empty) or ($gid_helpers | is-empty) {
		skip_test 'this test requires newuidmap and newgidmap'
	}
	let uid_range = $uid_ranges | first
	let gid_range = $gid_ranges | first

	{
		gid_map: {
			count: ($gid_range.count | into int),
			helper: ($gid_helpers | first | get path),
			host: ($gid_range.host | into int),
		},
		uid_map: {
			count: ($uid_range.count | into int),
			helper: ($uid_helpers | first | get path),
			host: ($uid_range.host | into int),
		},
	}
}

# Get the subordinate ID ranges that a server maps into its sandboxes by default and their layout, which are the ranges of the `tangram` entry in the mapped layout for a server that runs as root, and its user's first ranges in the rootless layout otherwise, or skip the test if the host cannot map them.
export def default_id_maps [] {
	if $nu.os-info.name != 'linux' {
		skip_test 'this test requires linux'
	}
	let uid = id -u | into int
	if $uid != 0 and ((which newuidmap | is-empty) or (which newgidmap | is-empty)) {
		skip_test 'this test requires newuidmap and newgidmap'
	}
	let owners = if $uid == 0 { ['tangram'] } else { [(id -un | str trim) ($uid | into string)] }
	let ranges = [/etc/subuid /etc/subgid] | each {|path|
		if not ($path | path exists) {
			skip_test 'this test requires subordinate uid and gid ranges'
		}
		let ranges = open --raw $path
			| lines
			| parse '{name}:{host}:{count}'
			| where { $in.name in $owners and $in.host =~ '^[0-9]+$' and $in.count =~ '^[1-9][0-9]*$' }
		if ($ranges | is-empty) {
			skip_test 'this test requires subordinate uid and gid ranges'
		}
		let range = $ranges | first
		{ count: ($range.count | into int), host: ($range.host | into int) }
	}
	let layout = if $uid == 0 { 'mapped' } else { 'rootless' }

	{ gid_map: ($ranges | get 1), layout: $layout, uid_map: ($ranges | get 0) }
}

# Get the arguments that bind the host's program and library directories into an empty sandbox root, including the Tangram store when the tests run in a Tangram sandbox.
export def program_binds [] {
	[/usr /bin /lib /lib64 /opt/tangram/store]
		| where { path exists }
		| each {|path| [--ro-bind ($path | path expand) $path] }
		| flatten
}

# Get the host of this machine, such as `x86_64-linux`.
export def current_host [] {
	let os = if $nu.os-info.name == 'macos' { 'darwin' } else { $nu.os-info.name }
	$'($nu.os-info.arch)-($os)'
}

export def artifact [artifact] {
	def inner [artifact: any, path: string] {
		let artifact = if ($artifact | describe) == 'string' {
			{ kind: 'file', contents: (doc $artifact), executable: false }
		} else if (($artifact | describe) | str starts-with 'record') {
			if $artifact.kind? != null {
				$artifact
			} else {
				{ kind: 'directory', entries: $artifact }
			}
		} else {
			$artifact
		}
		match $artifact.kind {
			'directory' => {
				try { mkdir $path }
				for entry in ($artifact.entries | transpose name value) {
					inner $entry.value ($path | path join $entry.name)
				}
			}
			'file' => {
				$artifact.contents | save $path
				if $artifact.executable {
					chmod +x $path
				}
				for pair in (($artifact.xattrs? | default {}) | transpose key value) {
					xattr_write $pair.key $pair.value $path
				}
			}
			'symlink' => {
				ln -s $artifact.path $path
			}
		}
	}
	let path = mktemp -d | path join 'artifact'
	inner $artifact $path
	$path
}

export def directory [entries: record] {
	{ kind: 'directory', entries: $entries }
}

export def file [
	--executable (-x)
	--xattrs: record
	contents?: string
] {
	{ kind: 'file', contents: (doc ($contents | default '')), executable: $executable, xattrs: $xattrs }
}

export def symlink [path: string] {
	{ kind: 'symlink', path: $path }
}

export def doc [string: string] {
	# Split the lines.
	mut lines = $string | split row "\n"

	# Remove the first line if it is empty or contains only whitespace.
	if ($lines | length) > 0 and (($lines | first | str trim | str length) == 0) {
		$lines = $lines | skip 1
	}
	if ($lines | length) > 0 {
		let last = $lines | last
		if ($last | str trim | str length) == 0 {
			$lines = $lines | drop
		}
	}

	# Get the common leading whitespace prefix. Filter out lines that are empty or contain only whitespace.
	let non_whitespace_lines = $lines | where { |line|
		let trimmed = $line | str trim
		($trimmed | str length) > 0
	}

	# Extract leading whitespace from each non-empty line.
	let leading_whitespace = $non_whitespace_lines | each { |line|
		$line | split chars | take while { |char| $char == "\t" or $char == " " } | str join
	}

	# Find the common prefix of all leading whitespace strings.
	let common_prefix = if ($leading_whitespace | length) > 0 {
		$leading_whitespace | reduce { |it, acc|
			let acc_len = $acc | str length
			let it_len = $it | str length
			let min_len = if $acc_len < $it_len { $acc_len } else { $it_len }
			mut prefix_len = 0
			let acc_chars = $acc | split chars
			let it_chars = $it | split chars
			for i in 0..<$min_len {
				if ($acc_chars | get $i) == ($it_chars | get $i) {
					$prefix_len = $prefix_len + 1
				} else {
					break
				}
			}
			$acc | str substring ..<$prefix_len
		}
	} else {
		""
	}

	let prefix_len = $common_prefix | str length

	# Remove the common prefix from each line and combine them with newlines.
	let result = $lines
		| each { |line|
			if ($line | str length) >= $prefix_len {
				$line | str substring $prefix_len..
			} else {
				$line
			}
		}
		| str join "\n"

	$result
}

# Extract the identity when a test compares IDs or calls an endpoint that accepts only an ID.
export def "referent node" [value?: string] {
	let input = $in
	let value = if $value == null { $input } else { $value }
	$value | str trim | split row '?' | first
}

# Extract the authorization tokens for a location from a printed referent.
export def "referent tokens" [location: string, value?: string] {
	let input = $in
	let value = if $value == null { $input } else { $value }
	$'http://localhost/($value | str trim)' | url parse | get params
	| where {|param| $param.key starts-with $'tokens[($location)][' }
	| get value
}

# Read the signed claims when a test verifies the permissions and expiration of a capability.
export def "token body" [value?: string] {
	let input = $in
	let value = if $value == null { $input } else { $value }
	tg authorization token decode $value | from json
}

# Decode the length-prefixed JSON header before reading the SSE stream.
export def "stream header" [] {
	let bytes = $in | into binary
	mut length = 0
	mut offset = 0
	loop {
		let byte = $bytes | bytes at $offset..$offset | into int
		$length = $length + (($byte | bits and 127) | bits shl (7 * $offset))
		$offset = $offset + 1
		if $byte < 128 { break }
		if $offset >= 10 { error make { msg: 'invalid stream header length' } }
	}
	let header = $bytes | bytes at $offset..<($offset + $length) | decode utf-8 | from json
	let stream = $bytes | bytes at ($offset + $length).. | decode utf-8
	{ header: $header, stream: $stream }
}

export def --env snapshot [
	--entries: list<string>
	--name: string
	--normalize (-n)
	--normalize-ids
	--path (-p)
	--redact (-r): oneof<list<string>, string>
	value: any
	inline?: string
] {
	let value = if $path {
		snapshot_path --entries $entries $value | to json -i 2
	} else {
		$value | to text
	}
	let redactions = if $redact == null {
		null
	} else if ($redact | describe) == 'string' {
		[$redact]
	} else {
		$redact
	}
	let value = if $redactions == null { $value } else { $value | redact ...$redactions }
	let value = if $normalize_ids {
		$value | normalize --normalize-ids
	} else if $normalize {
		$value | normalize
	} else {
		$value
	}
	let value = $value | normalize_tokens

	if $inline != null {
		snapshot_inline --span=(metadata $inline).span $value $inline
	} else {
		snapshot_file --name=$name $value
	}
}

def --env snapshot_inline [
	--span: record
	value: string
	inline: string
] {
	# Get the expected value by processing the snapshot with doc.
	let expected_value = doc $inline

	# If the values match, return early.
	if $value == $expected_value {
		return
	}

	# Save the inline snapshot.
	let test_path = $env.CURRENT_FILE
	let test_name = $test_path | path parse | get stem
	let test_directory_path = $test_path | path dirname
	let inline_path = $test_directory_path | path join $'($test_name).inline'

	# Read existing inline data or start fresh.
	mut inline_entries = if ($inline_path | path exists) {
		open $inline_path | from json
	} else {
		[]
	}

	# Get the exact file position using view files.
	let files = view files
	let file = $files | where { |f| $span.start >= $f.start and $span.start < $f.end } | first
	let position = $span.start - $file.start
	let length = $span.end - $span.start

	# Add this entry.
	$inline_entries = $inline_entries | append {
		position: $position,
		length: $length,
		old: $expected_value,
		new: $value,
	}

	$inline_entries | to json | save -f $inline_path

	error make {
		msg: 'the snapshot does not match',
		help: (diff $expected_value $value),
		label: {
			span: $span,
			text: 'the snapshot',
		},
	}
}

def --env snapshot_file [
	--name (-n): string
	value: string
] {
	# Get the snapshot path.
	let test_path = $env.CURRENT_FILE
	let test_name = $test_path | path parse | get stem
	let test_directory_path = $test_path | path dirname
	let snapshot_directory_path = $test_directory_path | path join $test_name
	if $name != null {
		try { mkdir -v $snapshot_directory_path }
	}
	let snapshot_path = if $name == null {
		$test_directory_path | path join $'($test_name).snapshot'
	} else {
		$snapshot_directory_path | path join $'($name).snapshot'
	}
	let pending_path = $snapshot_path | str replace '.snapshot' '.pending'
	let touched_path = $snapshot_path | str replace '.snapshot' '.touched'

	# Touch the snapshot.
	touch $touched_path

	# Error if the snapshot does not exist.
	if not ($snapshot_path | path exists) {
		$value | save -f $pending_path
		error make {
			msg: 'the snapshot does not exist',
			label: {
				span: (metadata $value).span,
				text: 'the value',
			}
		}
	}

	# Read the snapshot.
	let old_value = open $snapshot_path

	# Error if the new value does not match the old value.
	if $value != $old_value {
		$value | save -f $pending_path
		error make {
			msg: 'the snapshot does not match',
			help: (diff $snapshot_path $pending_path --path),
			label: {
				span: (metadata $value).span,
				text: 'the value',
			},
		}
	}
}

def snapshot_path [path: string, --entries: list<string>] {
	let $type = $path | path type
	if $type == 'dir' {
		let entries = ls -a $path
			| where name != ($path | path join '.') and name != ($path | path join '..')
			| where { |entry| $entries == null or ($entry.name | path basename) in $entries }
			| each { |entry|
					let name = $entry.name | path basename
					let artifact = snapshot_path $entry.name
					{ name: $name, artifact: $artifact }
				}
			| reduce -f {} { |entry, acc|
					$acc | insert $entry.name $entry.artifact
				}
		{ kind: 'directory', entries: $entries }
	} else if $type == 'file' {
		let contents = open $path
		let executable = ls -l $path | first | get mode | str contains 'x'
		let names = xattr_list $path | where { |name| $name starts-with 'user.tangram' }
		let xattrs = $names | reduce -f {} { |name, acc|
			let value = xattr_read $name $path | normalize
			$acc | insert $name $value
		}
		mut output = { kind: 'file', contents: $contents }
		if $executable {
			$output.executable = true
		}
		if not ($xattrs | is-empty) {
			$output.xattrs = $xattrs
		}
		$output
	} else if $type == 'symlink' {
		mut target = do -i { ls -l $path | first | get target }
		if $target == null {
			$target = (readlink $path | str trim)
		}
		{ kind: 'symlink', path: $target }
	}
}

export def --env "server spawn" [
	--busybox
	--cloud # Create a cloud-backed instance for the server.
	--config (-c): record
	--directory (-d): string
	--ignore-signals: list<string> # Start the server with these signals ignored.
	--inotify-limit: string # Set the inotify instances or watches limit to zero in a user namespace.
	--instance: record # Spawn the server in this instance.
	--name (-n): string
	--now: string # Set the server's simulated wall clock to an RFC 3339 timestamp.
	--quickjs # Use QuickJS as the JavaScript engine.
	--region: string # Set the server's region.
	--root # Run the server as root with passwordless sudo, in a directory on the file system with project quotas unless one is given.
	--url (-u): string
] {
	let use_fskit = (($env.TANGRAM_TEST_FSKIT? | default "") | str length) > 0
	let server_config = $config | default {}
	let topology_keys = [instance primary_region region regions]
	let invalid_topology_keys = $server_config | columns | where { |key| $key in $topology_keys }
	if not ($invalid_topology_keys | is-empty) {
		error make {
			msg: $'server config contains topology fields: ($invalid_topology_keys | str join ", ")'
			help: 'set topology with instance and server spawn arguments'
		}
	}

	# Create the instance unless one is given.
	if $cloud and $instance != null {
		error make { msg: '--cloud may not be combined with --instance' }
	}
	let instance = if $instance != null {
		$instance
	} else if $cloud {
		instance --cloud
	} else {
		instance
	}
	let use_cloud = $instance.cloud != null

	# Check that the server can run with the requested inotify limit.
	if $inotify_limit != null {
		if $inotify_limit not-in [instances watches] {
			error make { msg: '--inotify-limit must be instances or watches' }
		}
		if $root {
			error make { msg: '--inotify-limit may not be combined with --root' }
		}
		if $nu.os-info.name != 'linux' {
			error make { msg: '--inotify-limit requires linux' }
		}
		if (^unshare --user --map-root-user true | complete).exit_code != 0 {
			skip_test 'this test requires unprivileged user namespaces'
		}
	}

	# Get the Tangram executable that a server running as root runs.
	let root_tangram = if $root {
		let path = ^tangram_tests_runner quota tangram | str trim
		if ($path | is-empty) {
			skip_test 'this test requires passwordless sudo to run the server as root'
		}
		$path
	} else {
		null
	}

	# Create the server directory. Local instances own one directory, while every cloud server owns its own directory. A server running as root uses a directory on the file system with project quotas, which the runner removes with sudo.
	let directory_path = if $directory != null {
		$directory
	} else if $root {
		project_quota_directory
	} else if not $use_cloud {
		$instance.directory
	} else {
		mktemp -d
	}
	try { mkdir $directory_path }

	# Select QuickJS and Turso when requested. Cloud servers use PostgreSQL.
	let use_quickjs = $quickjs or (($env.TANGRAM_TEST_QUICKJS? | default "") | str length) > 0
	let use_turso = (($env.TANGRAM_TEST_TURSO? | default "") | str length) > 0 and not $use_cloud
	let overrides = if $use_quickjs { { runner: { javascript: { engine: 'quickjs' } } } } else { {} }
	let overrides = if $use_turso {
		$overrides | merge deep { database: { kind: 'turso', path: 'database.sqlite3' } }
	} else {
		$overrides
	}

	# Create the config from the instance's config for the region, with the server's config merged.
	let region_args = if $region == null { [] } else { ['--region' $region] }
	let server_json = $overrides | merge deep $server_config | to json --raw
	let config = ^tangram_tests_runner instance config --instance ($instance | to json --raw) --config $server_json ...$region_args | from json

	# Give the index in a given directory the same semaphore names across servers and restarts.
	let config = if $directory != null and $config.index.kind? == 'lmdb' and $server_config.index?.posix_sem_prefix? == null {
		let path = $directory_path | path join ($config.index.path? | default 'index.lmdb') | path expand
		let prefix = $'/tgi-($path | hash sha256 | str substring 0..15)'
		$config | upsert index.posix_sem_prefix $prefix
	} else {
		$config
	}

	# Use FSKit for the VFS when it is enabled and available.
	let vfs = $config | get --optional vfs
	let config = if not $use_fskit or $vfs == null or $vfs == false {
		$config
	} else if (($vfs | describe) | str starts-with 'record') {
		$config | upsert vfs ($vfs | upsert kind 'fskit')
	} else {
		$config | upsert vfs { kind: 'fskit' }
	}
	# Give a server running as root the test's project IDs, because project quotas are shared by every server on the file system.
	let config = if $root {
		let project_ids = $env.TANGRAM_TEST_PROJECT_IDS | from json
		$config | merge deep { runner: { resources: { filesystem_project_ids: $project_ids } } }
	} else {
		$config
	}

	# Start the server's virtual clock at the requested time.
	let config = if $now == null { $config } else { $config | upsert advanced (($config.advanced? | default {}) | upsert clock { start: $now }) }
	let config_path = mktemp -d
	let config_path = $config_path | path join 'config.json'
	$config | to json | save -f $config_path

	# Determine the url.
	let url = $url | default ($config.http?.listeners?.0?.url? | default (unix_socket_url $directory_path))
	$env.TANGRAM_URL = $url
	clear_inherited_env

	# Create a path for the server's captured output.
	let log_path = ($config_path | path dirname | path join 'log')
	touch $log_path
	# Record the virtual clock's time, so that a restarted server resumes from it.
	let clock_path = if $now == null {
		null
	} else {
		let clock_path = $config_path | path dirname | path join 'clock'
		$now | save -f $clock_path
		$clock_path
	}

	# Create and start the server.
	let vfs = $config | get --optional vfs
	let checkout_directory_name = if $vfs == null or $vfs == false { 'store' } else { 'checkouts' }
	let checkout_directory = $directory_path | path join $checkout_directory_name
	let name = $name | default 'server'
	let server = {
		checkout_directory: $checkout_directory,
		clock: $clock_path,
		config: $config,
		config_path: $config_path,
		directory: $directory_path,
		exit: ($config_path | path dirname | path join 'exit'),
		ignore_signals: ($ignore_signals | default []),
		inotify_limit: $inotify_limit,
		instance: $instance,
		log: $log_path,
		macos_app_group_socket: null,
		name: $name,
		pid: null,
		root_tangram: $root_tangram,
		supervisor: ($config_path | path dirname),
		url: $url,
	}
	let server = server start $server

	# Tag busybox if requested.
	if $busybox {
		skip_test --offline
		let path = mktemp -d
		let source = '
			const SOURCES: Record<string, { url: string, checksum: tg.Checksum }> = {
				"aarch64-darwin": {
					url: "https://github.com/tangramdotdev/bootstrap/releases/download/v2026.09.16/utils_aarch64_darwin.tar.zst",
					checksum: "sha256:164b27c527541c1695d0ad9ca5ccb65b495315770ca2916c9c2b7f691d002dc4",
				},
				"x86_64-darwin": {
					url: "https://github.com/tangramdotdev/bootstrap/releases/download/v2026.09.16/utils_x86_64_darwin.tar.zst",
					checksum: "sha256:10b0cf8ca64429f4362f8aaded78326d418db8a1d4d7f2fa91a5f8019dbb49de",
				},
				"aarch64-linux": {
					url: "https://github.com/tangramdotdev/bootstrap/releases/download/v2026.09.16/utils_aarch64_linux.tar.zst",
					checksum: "sha256:316b1b5d96bbf7b6e411f507a41c87e2dc8b43cd6c98960c20d64d3a5390b3a4",
				},
				"x86_64-linux": {
					url: "https://github.com/tangramdotdev/bootstrap/releases/download/v2026.09.16/utils_x86_64_linux.tar.zst",
					checksum: "sha256:c60c8c54913fd8be2b8614c8abe0b2bb9752fc4ebf5d3a0a13e81701020078cf",
				},
			};

			export const env = (host?: string) => {
				const host_ = host ?? tg.host.current;
				tg.assert(typeof host_ === "string");
				const kv = Object.entries(SOURCES).find(([k, _]) => k === host_);
				tg.assert(kv, `unknown host: ${host_}`);
				const { url, checksum } = kv[1];
				const dir = tg.download(url, checksum, { mode: "extract" }).then(tg.Directory.expect);
				return { PATH: tg.Mutation.suffix(tg`${dir}/bin`, ":") };
			};

			export default env;
		';
		$source | save ($path | path join 'tangram.ts')
		if ($config.authentication?.users?.providers?.insecure? | default false) {
			let alice = tg -c ($config_path) login --verbose --name alice | from json
			tg -c ($config_path) --token ($alice.token) tag 'busybox' $path
			tg -c ($config_path) --token ($alice.token) grant public tag_read 'busybox'
		} else {
			tg check $path
			tg -c ($config_path) tag 'busybox' $path
		}
		rm -rf $path
	}

	$server
}

# Check in a path on a temporary single server and push it to a server in multi-server mode, which does not support check-in.
export def "checkin push" [server: record, path: string, --token: string] {
	let remote = if $token == null { { url: $server.url } } else { { token: $token, url: $server.url } }
	let checkin = server spawn --name checkin --config { remotes: { default: $remote } }
	let id = tg --url $checkin.url checkin --no-tokens $path | referent node
	tg --url $checkin.url push $id | ignore
	server stop $checkin
	$id
}

export def --env "server start" [server: record] {
	# Wait for the previous supervisor, which finishes shortly after its server exits.
	if (server_is_running $server) {
		let output = ^tangram_tests_supervisor wait --directory $server.supervisor --timeout 10 | complete
		if $output.exit_code != 0 {
			error make { msg: 'the server is already running' }
		}
	}

	# Record every semaphore name before startup can create it.
	let config = open $server.config_path
	let prefixes = [$config.index?.posix_sem_prefix? $config.cache?.posix_sem_prefix?] | compact | uniq
	let names = $prefixes | each {|prefix| [$'($prefix)r' $'($prefix)w'] } | flatten
	if not ($names | is-empty) {
		let root = $env.TMPDIR? | default ($server.config_path | path dirname)
		(($names | str join "\n") + "\n") | save --append ($root | path join 'posix_semaphores')
	}

	# Resume the virtual clock from its latest recorded time.
	if $server.clock? != null {
		let now = open --raw $server.clock | str trim
		$config | upsert advanced.clock.start $now | to json | save -f $server.config_path
	}

	# Record VFS intent before launch so cleanup still finds it after a crash.
	mark_vfs_cleanup $server

	# Create the environment.
	mut environment = {}
	let macos_app_group_socket = create_macos_app_group_socket_path $server
	if $macos_app_group_socket != null {
		$environment = $environment | upsert TANGRAM_MACOS_APP_GROUP_SOCKET $macos_app_group_socket
	}
	let environment = $environment

	# Start the server under the supervisor, which waits for it to signal readiness and removes the socket after it exits.
	let supervisor = $server.config_path | path dirname
	track_supervisor $supervisor
	rm -f ($supervisor | path join 'error')
	let remove = if $macos_app_group_socket == null { [] } else { [--remove $macos_app_group_socket] }
	let command = [-c $server.config_path -d $server.directory -u $server.url serve]
	let command = if $server.root_tangram? != null {
		root_command $server.directory [$server.root_tangram ...$command]
	} else if $server.inotify_limit? != null {
		inotify_limit_command $server.inotify_limit [tangram ...$command]
	} else {
		[tangram ...$command]
	}
	let ignore_signals = $server.ignore_signals? | default []
	let command = if ($ignore_signals | is-empty) {
		$command
	} else {
		ignore_signals_command $ignore_signals $command
	}
	let output = try {
		with-env $environment {
			^tangram_tests_supervisor start --description server --directory $supervisor --name $server.name --notify ...$remove -- ...$command
		} | from json
	} catch {
		let error_path = $supervisor | path join 'error'
		let message = if ($error_path | path exists) { open --raw $error_path } else { $'($server.name) did not start' }
		error make { msg: $message }
	}
	$env.TANGRAM_URL = $server.url
	clear_inherited_env
	let server = $server
		| upsert exit ($supervisor | path join 'exit')
		| upsert macos_app_group_socket $macos_app_group_socket
		| upsert pid $output.server
		| upsert supervisor $supervisor

	$server
}

export def "server stop" [server: record] {
	let supervisor = $server.supervisor?
	if $supervisor != null {
		^tangram_tests_supervisor stop --directory $supervisor
	}
	remove_macos_app_group_socket $server.macos_app_group_socket?
}

export def --env "server restart" [server: record] {
	server stop $server
	let server = server start $server

	$server
}

# Create a command that runs a server as root with passwordless sudo, without the capability to exceed resource limits, so that the kernel enforces its quotas. Sudo clears the environment, so the command passes the notify socket through sudo explicitly. The server creates its socket with an empty umask so that the client can connect, keeps its temporary files in its directory so that the runner removes them, and is killed by the parent death signal if sudo is killed.
def root_command [directory: string, command: list<string>] {
	let temp = $directory | path join 'root_tmp'
	mkdir $temp
	^chmod 1777 $temp
	let relay = 'exec sudo -n env "NOTIFY_SOCKET=$NOTIFY_SOCKET" "$@"'
	let server = 'umask 000 && exec "$@"'

	[sh -c $relay sh $'TMPDIR=($temp)' setpriv --pdeathsig KILL --bounding-set=-sys_resource -- sh -c $server sh ...$command]
}

# Create a command that ignores signals and then executes the command, which inherits the ignored signals.
def ignore_signals_command [signals: list<string>, command: list<string>] {
	let script = 'signals="$1" && shift && trap "" $signals && exec "$@"'

	[sh -c $script sh ($signals | str join ' ') ...$command]
}

# Limit an inotify resource in an outer user namespace, then map the server back to its original user in an inner namespace that inherits the limit.
def inotify_limit_command [limit: string, command: list<string>] {
	let uid = ^id -u | str trim
	let gid = ^id -g | str trim
	let script = $'echo 0 > /proc/sys/user/max_inotify_($limit) && gid="$1" && shift && exec unshare --user --map-user="$0" --map-group="$gid" -- "$@"'

	[unshare --user --map-root-user -- sh -c $script $uid $gid ...$command]
}

def server_is_running [server: record] {
	let supervisor = $server.supervisor?
	if $supervisor == null {
		return false
	}

	(^tangram_tests_supervisor status --directory $supervisor | complete).exit_code == 0
}

# Record a supervisor directory so the test cleanup stops its process.
export def track_supervisor [directory: string] {
	let path = $env.TMPDIR? | default ($nu.temp-dir? | default $nu.temp-path?) | path join $supervisors_name
	let tracked = if ($path | path exists) { open --raw $path | lines } else { [] }
	if $directory not-in $tracked {
		$directory ++ "\n" | save --append $path
	}
}

def create_macos_app_group_socket_path [server: record] {
	let vfs = $server.config.vfs?
	let kind = if ($vfs | describe) =~ '^record' { $vfs.kind? } else { null }
	if $nu.os-info.name != 'macos' or $kind != 'fskit' {
		return null
	}
	# Put the socket in the directory shared with the extension so unsigned test servers do not need access to the protected app group container.
	$server.directory | path join 'fskit.sock'
}

def remove_macos_app_group_socket [path] {
	if $path != null {
		try { rm -f $path }
	}
}

# Set a server's virtual clock.
export def set_time [server: record, now: string] {
	clock $server set $now
}

# Advance a server's virtual clock.
export def advance_time [server: record, duration: duration] {
	let milliseconds = $duration / 1ms | math round
	clock $server advance $'($milliseconds)ms'
}

# Advance the virtual clocks of several servers by the same duration.
export def advance_times [servers: list<record>, duration: duration] {
	for server in $servers {
		advance_time $server $duration
	}
}

# Run a clock command against a server with its root token, and record the resulting time so that a restart resumes from it.
def clock [server: record, ...args: string] {
	if $server.clock? == null {
		error make { msg: 'the server does not have a virtual clock' }
	}
	let token = $server.config.authentication?.root?.token?
	let token_args = if $token == null { [] } else { [--token $token] }
	let output = tg --url $server.url ...$token_args clock ...$args | from json
	$output.now | save -f $server.clock
}

# Stop a server, so that its output is complete, and return the distinct errors
# it logged as '<target> <message>'. The server must have been spawned with
# `--config { tracing: { stderr_format: 'json' } }`.
export def server_errors [server: record] {
	server stop $server
	open --raw $server.log
		| lines
		| each { try { from json } catch { null } }
		| compact
		| where { |event| try { $event.level? == 'ERROR' } catch { false } }
		| each { |event| $"($event.target) ($event.fields.message)" }
		| uniq
		| sort
}

export def instance [
	--cloud
	--config: record
	--primary-region: string
	--regions: list
] {
	if $cloud {
		skip_test --cloud
	}
	let use_fskit = (($env.TANGRAM_TEST_FSKIT? | default "") | str length) > 0
	let args = [
		(if $cloud { ['--cloud'] } else { [] })
		(if $config != null { ['--config' ($config | to json --raw)] } else { [] })
		(if $primary_region != null { ['--primary-region' $primary_region] } else { [] })
		($regions | default [] | each { |region| ['--region' $region.name] } | flatten)
		(if $use_fskit { ['--semaphore-namespace' (identifiers).app_group_identifier] } else { [] })
	] | flatten
	^tangram_tests_runner instance create ...$args | from json
}

export def "instance region url" [instance: record, region: string] {
	let url = $instance.regions | get --optional $region
	if $url == null {
		error make { msg: $'the instance does not contain region ($region)' }
	}

	$url
}

def unix_socket_url [directory: string] {
	$'http+unix://($directory | url encode --all)%2Fsocket'
}

export def diff [old: string, new: string, --path] {
	let old_path = if $path { $old } else { let t = mktemp; $old | save -f $t; $t }
	let new_path = if $path { $new } else { let t = mktemp; $new | save -f $t; $t }
	let result = delta --file-style=omit --hunk-header-style=omit --no-gitconfig $old_path $new_path | complete | get stdout
	if not $path { rm $old_path $new_path }
	$result
}

# Encode authorization tokens with `tg authorization token encode`, and create a module that exports a `token` function, which returns them by resource, expiration, permissions, and secret ID, for tests of how clients handle tokens.
export def "token module" [specs: list<record>] {
	let tokens = $specs | reduce --fold {} { |spec, tokens|
		let secret_id = $spec.secret_id? | default 0 | into string
		let expires_at = $spec.expires_at | into string
		let principal = $spec.principal? | default ''
		let principal_args = if ($principal | is-empty) { [] } else { [--principal $principal] }
		let sync = $spec.sync? | default ''
		let sync_args = if ($sync | is-empty) { [] } else { [--sync $sync] }
		let permissions = $spec.permissions | each { |permission| [--permission $permission] } | flatten
		let token = tg authorization token encode --resource $spec.resource --expires-at $expires_at --secret-id $secret_id ...$principal_args ...$sync_args ...$permissions | str trim
		let key = [$spec.resource $expires_at ($spec.permissions | str join ',') $secret_id $sync $principal] | str join '|'
		$tokens | upsert $key $token
	}
	[
		$'const tokens: Record<string, string> = ($tokens | to json --raw);'
		'export const token = (resource: string, expiresAt: number | bigint, permissions: Array<string>, secretId = 0, sync = "", principal = ""): string => {'
		'	const key = [resource, String(expiresAt), permissions.join(","), String(secretId), sync, principal].join("|");'
		'	const value = tokens[key];'
		'	if (value === undefined) throw new Error(`missing the token ${key}`);'
		'	return value;'
		'};'
	] | str join "\n"
}

export def --env success [
	output: record
	message?: string
] {
	if $output.exit_code != 0 {
		error make {
			msg: ($message | default 'the process failed'),
			label: {
				span: (metadata $output).span,
				text: 'the output',
			},
			help: $output.stderr,
		}
	}
}

# Skip the test, reporting the reason. With --cloud or --offline, skip only when the cloud databases or the network are not available. The runner treats exit code 77 as skipped rather than passed or failed. This is named skip_test because skip is a Nushell builtin.
export def skip_test [
	reason?: string
	--cloud # Skip the test only when the cloud databases are not available.
	--offline # Skip the test only when the runner was invoked with --offline.
] {
	if $cloud and $offline {
		error make { msg: '--cloud may not be combined with --offline' }
	}
	if $cloud and (($env.TANGRAM_TEST_CLOUD? | default '') | str length) > 0 {
		return
	}
	if $offline and (($env.TANGRAM_TEST_OFFLINE? | default '') | str length) == 0 {
		return
	}
	let reason = if $reason != null {
		$reason
	} else if $cloud {
		'this test requires cloud databases'
	} else if $offline {
		'this test requires network access'
	} else {
		error make { msg: 'skip_test requires a reason' }
	}
	print --stderr $reason
	let path = $env.TANGRAM_TEST_SKIP_PATH? | default ''
	if not ($path | is-empty) {
		$reason | save --force $path
	}
	exit 77
}

# Create a directory on the file system with project quotas, which the runner creates when passwordless sudo is available, or skip the test.
export def project_quota_directory [] {
	let directory = ^tangram_tests_runner quota directory | str trim
	if ($directory | is-empty) {
		skip_test 'this test requires a file system with project quotas, which the runner creates when passwordless sudo is available'
	}

	$directory
}

# Determine whether the running kernel has enabled the FUSE io_uring transport.
export def fuse_io_uring_available [] {
	if $nu.os-info.name != 'linux' {
		return false
	}
	let path = '/sys/module/fuse/parameters/enable_uring'
	if not ($path | path exists) {
		return false
	}
	try {
		(open --raw $path | str trim | str lowercase) in ['1' 'y']
	} catch {
		false
	}
}

# Clear the environment that a parent Tangram process set for itself.
def --env clear_inherited_env [] {
	let reserved = $env | columns | where { |name| $name starts-with 'TANGRAM_ENV_' }
	hide-env --ignore-errors TANGRAM_OUTPUT TANGRAM_TOKEN ...$reserved
}

# Watch a checkpoint on the server in $env.TANGRAM_URL by default. A watch pauses each matching hit, or counts it without pausing it with --count.
export def "checkpoint watch" [
	name: string
	--count
	--params: record
	--token: string
	--url: string
] {
	let connection = [
		(if $url == null { [] } else { [--url $url] })
		(if $token == null { [] } else { [--token $token] })
	] | flatten
	let params = $params | default {} | to json --raw
	let mode = if $count { [--count] } else { [] }
	let watch = tg ...$connection checkpoint watch $name --params $params ...$mode | from json | get watch

	{ connection: $connection, name: $name, watch: $watch }
}

# Wait for a paused hit of a watched checkpoint and return it, or with --count, wait until a counting watch has seen at least that many hits and return the count.
export def "checkpoint wait" [
	checkpoint: record
	--after: int
	--count: int
	--timeout: duration = 30sec
] {
	let seconds = $timeout / 1sec | math ceil
	let after = if $after == null { [] } else { [--after ($after | into string)] }
	let count = if $count == null { [] } else { [--count ($count | into string)] }
	let output = tg ...$checkpoint.connection checkpoint wait --timeout $'($seconds)s' $checkpoint.name $checkpoint.watch ...$after ...$count | complete
	if $output.exit_code != 0 {
		error make {
			msg: $'the checkpoint ($checkpoint.name) did not reach a hit within ($timeout)'
			help: $output.stderr
		}
	}

	$output.stdout | from json
}

# Get the number of matching hits that a watched checkpoint has seen.
export def "checkpoint count" [checkpoint: record] {
	tg ...$checkpoint.connection checkpoint count $checkpoint.name $checkpoint.watch | from json | get count
}

# Let a paused hit of a watched checkpoint continue.
export def "checkpoint continue" [checkpoint: record, hit: int = 0] {
	tg ...$checkpoint.connection checkpoint continue $checkpoint.name $checkpoint.watch $hit
}

# Wait for a hit of a watched checkpoint, let it continue, and return it.
export def "checkpoint pass" [
	checkpoint: record
	--after: int
	--timeout: duration = 30sec
] {
	let result = if $after == null {
		checkpoint wait $checkpoint --timeout $timeout
	} else {
		checkpoint wait $checkpoint --after $after --timeout $timeout
	}
	checkpoint continue $checkpoint $result.hit

	$result
}

# Stop watching a checkpoint, which lets every paused hit continue.
export def "checkpoint unwatch" [checkpoint: record] {
	tg ...$checkpoint.connection checkpoint unwatch $checkpoint.name $checkpoint.watch
}

# Read the pid of the server that holds the lock in a directory.
export def server_pid [directory: string] {
	open --raw ($directory | path join 'lock') | from json | get pid
}

# Wait for a process to exit. Unlike polling `ps`, this returns as soon as the process exits.
export def wait_for_exit [
	pid: int
	message?: string
	--timeout: duration = 60sec
] {
	let seconds = $timeout / 1sec | math ceil
	let output = ^tangram_tests_supervisor exit --pid $pid --timeout $seconds | complete
	if $output.exit_code != 0 {
		error make { msg: ($message | default $'the process ($pid) did not exit within ($timeout)') }
	}
}

# Spawn a process in place of a server that holds the lock in a directory and names itself in the lock file with a manager, and that ignores SIGINT and SIGTERM, so that only SIGKILL stops it. `stubborn_server ping` returns once the process answers, and the process's job sends its completed output to the main job when it exits.
export def stubborn_server [directory: string, manager: string = 'cli'] {
	mkdir $directory
	let fifos = mktemp --directory
	let ready = $fifos | path join 'ready'
	let ping = $fifos | path join 'ping'
	let pong = $fifos | path join 'pong'
	^mkfifo $ready $ping $pong
	let script = '
import fcntl, json, os, signal, sys
signal.signal(signal.SIGINT, signal.SIG_IGN)
signal.signal(signal.SIGTERM, signal.SIG_IGN)
lock = open(sys.argv[1], "w")
fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
lock.write(json.dumps({"manager": sys.argv[2], "pid": os.getpid()}))
lock.flush()
with open(sys.argv[3], "w") as ready:
	ready.write("ready")
while True:
	with open(sys.argv[4]) as ping:
		ping.read()
	with open(sys.argv[5], "w") as pong:
		pong.write("pong")
'
	let lock = $directory | path join 'lock'
	let job = job spawn {
		^python3 -c $script $lock $manager $ready $ping $pong | complete | job send 0
	}
	open --raw $ready | collect | ignore
	{ job: $job, ping: $ping, pong: $pong }
}

# Wait for a stubborn server to answer, which shows that it is still running.
export def "stubborn_server ping" [server: record] {
	'ping' | save --append $server.ping
	open --raw $server.pong | collect | ignore
}

# Wait until a server's log contains some text, following the log rather than polling it.
export def wait_for_log [
	server: record
	text: string
	--timeout: duration = 10sec
] {
	let seconds = $timeout / 1sec | math ceil
	let fifo = mktemp --directory | path join fifo
	let script = 'mkfifo "$3"; tail -n +1 -f "$1" > "$3" & pid=$!; grep -q -m1 -F -- "$2" < "$3"; status=$?; kill $pid; wait $pid 2> /dev/null; rm -f "$3"; exit $status'
	let output = ^timeout $seconds bash -c $script _ $server.log $text $fifo | complete
	if $output.exit_code != 0 {
		error make { msg: $'the server log did not contain "($text)" within ($timeout)' }
	}
}

# Wait until a file is larger than a size, following the file rather than polling it. Return false if the timeout passes first.
export def wait_for_growth [
	path: string
	size: int
	--timeout: duration = 10sec
] {
	let seconds = $timeout / 1sec | math ceil
	let fifo = mktemp --directory | path join fifo
	let script = 'mkfifo "$3"; tail -c +"$(( $2 + 1 ))" -f "$1" > "$3" & pid=$!; head -c 1 < "$3" > /dev/null; status=$?; kill $pid; wait $pid 2> /dev/null; rm -f "$3"; exit $status'
	let output = ^timeout $seconds bash -c $script _ $path $size $fifo | complete

	$output.exit_code == 0
}

# Redact literal strings in the input for snapshotting.
export def redact [...redactions: string] {
	mut output = $in
	for redaction in ($redactions | sort-by { |redaction| $redaction | str length } --reverse) {
		$output = $output | str replace --all $redaction '<redacted>'
	}
	$output
}

export def --env failure [
	output: record
	message?: string
] {
	if $output.exit_code == 0 {
		error make {
			msg: ($message | default 'the process succeeded'),
			label: {
				span: (metadata $output).span,
				text: 'the output',
			},
			help: $output.stderr,
		}
	}
}

export def xattr_list [path: string] {
	match $nu.os-info.name {
		'macos' => { xattr $path | lines }
		'linux' => { getfattr -m '.' $path | complete | get stdout | lines | where { |l| not ($l starts-with '#') and $l != '' } }
	}
}

export def xattr_read [name: string, path: string] {
	match $nu.os-info.name {
		'macos' => { xattr -p $name $path | str trim }
		'linux' => { getfattr -n $name --only-values $path | str trim }
	}
}

export def xattr_write [name: string, value: string, path: string] {
	match $nu.os-info.name {
		'macos' => { xattr -w $name $value $path }
		'linux' => { setfattr -n $name -v $value $path }
	}
}

# Normalize runtime IDs and tokens in a string for snapshotting. With --normalize-ids, include content-addressed IDs. The length floor keeps identifiers such as `pcs_id` from being normalized.
export def normalize [value?: string, --normalize-ids] {
	let input = $in
	let value = ($value | default $input)

	mut output = $value
	mut numeric_process_index = 0
	for id in ($output | parse --regex 'id = (?<id>[0-9]+)' | get id | uniq) {
		if $numeric_process_index > 9 {
			error make { msg: 'too many IDs to normalize for the prefix' }
		}
		let digit = $numeric_process_index | into string
		let replacement = 'pcs_00' + (0..<26 | each { $digit } | str join)
		$numeric_process_index += 1
		$output = $output | str replace --all $'id = ($id)' $'id = ($replacement)'
	}

	let prefixes = if $normalize_ids {
		[blb cmd dir err fil gph grp grt org pcs rmt sbx sym tag usr]
	} else {
		[err grp grt org pcs rmt sbx tag usr]
	}
	let prefixes_pattern = $prefixes | str join '|'
	let pattern = '(?<id>(' + $prefixes_pattern + ')_[a-z0-9]{20,})'
	mut counters = {}
	for id in ($output | parse --regex $pattern | get id | uniq) {
		let prefix = ($id | split row '_' | first)
		let suffix = ($id | split row '_' | last)
		let index = ($counters | get --optional $prefix | default 0)
		if $index > 9 {
			error make { msg: 'too many IDs to normalize for the prefix' }
		}
		let header_length = if ($suffix | str length) < 2 { $suffix | str length } else { 2 }
		let header = ($suffix | str substring 0..<$header_length)
		let digit = ($index | into string)
		let replacement_length = ($suffix | str length) - $header_length
		let replacement_suffix = if $replacement_length <= 0 {
			''
		} else {
			0..<$replacement_length | each { $digit } | str join
		}
		let replacement = $'($prefix)_($header)($replacement_suffix)'
		$counters = ($counters | upsert $prefix ($index + 1))
		$output = $output | str replace --all $id $replacement
	}

	$output | normalize_tokens
}

# Normalize authorization tokens in a string for snapshotting. Tokens are never stable.
export def normalize_tokens [value?: string] {
	let input = $in
	mut output = ($value | default $input)
	$output = $output | str replace --all --regex '([?&]token=|"token":\s*")[A-Za-z0-9._~%+/=-]+' '${1}<token>'
	# Match ID-encoded tokens that stand alone, contain a non-hex symbol, and are longer than any ID body.
	$output = $output | str replace --all --regex '(?<![A-Za-z0-9_])(?=[0-9a-z]*[g-z])[0-9a-hjkmnp-tv-z]{60,}(?![A-Za-z0-9_])' '<token>'

	$output
}

# Remove this test's semaphore names after its processes have stopped.
export def cleanup_posix_semaphores [temp_path: string] {
	^tangram_tests_runner semaphore cleanup $temp_path
}

export def cleanup_background_jobs [temp_path: string] {
	# Stop the supervised servers in the reverse order of their starts, so they can tear down their sandboxes and mounts.
	let path = $temp_path | path join $supervisors_name
	let supervisors = if ($path | path exists) { open --raw $path | lines | where { $in != '' } } else { [] }
	for supervisor in ($supervisors | reverse) {
		try { ^tangram_tests_supervisor stop --directory $supervisor }
	}

	# Kill every remaining test job and its process group, including unlabelled helpers and mock services.
	for job in (job list) {
		let pids = $job.pids? | default []
		if not ($pids | is-empty) {
			let targets = $pids | each { |pid| [$'-($pid)' $'($pid)'] } | flatten
			try { ^kill -TERM -- ...$targets e> /dev/null }
		}
		try { job kill $job.id }
	}
}

def mark_vfs_cleanup [server: record] {
	let config = $server.config? | default {}
	let file_config = try { open $server.config_path } catch { {} }
	let enabled = (config_uses_vfs $config) or (config_uses_vfs $file_config)
	if not $enabled {
		return
	}
	let root = $env.TMPDIR? | default ($server.config_path | path dirname)
	'' | save --force ($root | path join $vfs_cleanup_marker_name)
}

def config_uses_vfs [config: record] {
	let vfs = $config | get --optional vfs

	$vfs == true or (($vfs | describe) | str starts-with 'record')
}
