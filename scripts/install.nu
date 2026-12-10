#!/usr/bin/env nu

const repository_path = path self '../'

# Build and install the CLI with a tg symlink.
def main [
	--bootstrap # Build with Cargo alone, instead of compiling the dependencies in sandboxes with the rustc proxy, which requires a running server.
	--dev # Use the dev profile instead of the release profile.
	--directory: path = ~/.tangram/bin # The directory in which to install the CLI.
] {
	# Build the CLI.
	cd $repository_path
	let profile = if $dev { 'debug' } else { 'release' }
	let profile_args = if $dev { ['--profile', 'dev'] } else { ['--release'] }
	let commit = python3 scripts/version.py | str trim
	let build_args = ['build', '--all-features', ...$profile_args, '--package', 'tangram_cli', '--bin', 'tangram']
	with-env { TANGRAM_CLI_COMMIT_HASH: $commit } {
		if $bootstrap {
			cargo ...$build_args
		} else {
			tg run --build ./build.tg.ts#run -- ...$build_args
		}
	}
	let target_path = cargo metadata --format-version 1 --no-deps | from json | get target_directory
	let source_path = $target_path | path join $profile tangram

	# Install the binary and the symlink.
	let directory = $directory | path expand
	let binary_path = $directory | path join tangram
	let link_path = $directory | path join tg
	for path in [$binary_path $link_path] {
		if ($path | path type) == dir {
			error make { msg: $"the install destination is a directory: ($path)" }
		}
	}
	mkdir $directory
	^install -m 755 $source_path $binary_path
	^ln -sfn tangram $link_path

	let symbol = if (is-terminal --stderr) and ($env.NO_COLOR? == null) {
		$"(ansi green)✓(ansi reset)"
	} else {
		'✓'
	}
	print -e $"($symbol) installed ($binary_path)"
	print -e $"($symbol) linked ($link_path) -> tangram"
}
