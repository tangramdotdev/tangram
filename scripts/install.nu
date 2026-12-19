#!/usr/bin/env nu

const repository_path = path self '../'

# Build and install the CLI or update a running systemd unit.
def --wrapped main [
	--bootstrap # Use the caller’s environment when invoked through Tangram.
	--dev # Use the dev profile and enable all features unless a feature flag is given.
	--help(-h) # Show the command's help.
	--directory: path # The directory in which to install the CLI, which is ~/.tangram/bin by default.
	--unit: string # Replace the running unit's executable with sudo and restart the unit.
	--url: string # Also require the restarted server to answer a health check at this URL.
	...features: string # Cargo's --features (-F), --all-features, and --no-default-features flags.
] {
	if $help { return (help main) }
	for flag in $features {
		if ($flag | str starts-with '-') and $flag !~ '^(-F.*|--features(=.*)?|--all-features|--no-default-features)$' {
			error make { msg: $"unknown install flag ($flag)" }
		}
	}
	if $directory != null and $unit != null {
		error make { msg: '--directory and --unit cannot be passed together' }
	}
	if $url != null and $unit == null {
		error make { msg: '--url requires --unit' }
	}
	if $url == '' {
		error make { msg: '--url must not be empty' }
	}

	let target = if $unit != null { unit_target $unit }

	# Find the executable that the build creates, and reject a unit that runs it, because the build replaces it before the unit can be checked and rolled back.
	cd $repository_path
	let profile = if $dev { 'debug' } else { 'release' }
	let target_path = cargo metadata --locked --format-version 1 --no-deps | from json | get target_directory
	let source_path = $target_path | path join $profile tangram
	if $target != null and ($target.executable | path expand) == ($source_path | path expand) {
		error make { msg: $"($target.unit) runs the build's output at ($source_path), so build and restart the unit instead" }
	}

	# Build the CLI.
	let profile_args = if $dev { ['--profile', 'dev'] } else { ['--release'] }
	let commit = python3 scripts/version.py | str trim
	let feature_args = if $dev and ($features | is-empty) { ['--all-features'] } else { $features }
	let build_args = ['build', '--locked', ...$feature_args, ...$profile_args, '--package', 'tangram_cli', '--bin', 'tangram']
	with-env { TANGRAM_CLI_COMMIT_HASH: $commit } {
		cargo ...$build_args
	}

	if $target != null {
		let url_args = if $url != null { [$url] } else { [] }
		^sudo flock --no-fork ($target.executable | path dirname) bash scripts/install-unit.sh $source_path $target.unit $target.executable ...$url_args
		return
	}

	# Install the binary and the symlinks.
	let directory = $directory | default '~/.tangram/bin' | path expand
	let binary_path = $directory | path join tangram
	let links = [tg tgx] | each {|name| $directory | path join $name }
	for path in [$binary_path ...$links] {
		if ($path | path type) == dir {
			error make { msg: $"the install destination is a directory: ($path)" }
		}
	}
	mkdir $directory
	^install -m 755 $source_path $binary_path
	for link in $links {
		^ln -sfn tangram $link
	}

	let symbol = if (is-terminal --stderr) and ($env.NO_COLOR? == null) {
		$"(ansi green)✓(ansi reset)"
	} else {
		'✓'
	}
	print -e $"($symbol) installed ($binary_path)"
	for link in $links {
		print -e $"($symbol) linked ($link) -> tangram"
	}
}

# Resolve the unit and its executable before building the replacement.
def unit_target [name: string] {
	let properties = ^systemctl show --property Id,LoadState,ExecStart -- $name | lines
	let units = $properties | parse 'Id={unit}'
	if ($units | length) != 1 or 'LoadState=loaded' not-in $properties {
		error make { msg: $"failed to find one loaded unit named ($name)" }
	}
	let unit = $units.0.unit
	let commands = $properties | where { $in | str starts-with 'ExecStart=' } | parse --regex '\{ path=(?<path>.*?) ; argv\[\]='
	if ($commands | length) != 1 {
		error make { msg: $"expected one ExecStart command for ($unit)" }
	}
	let executable = $commands.0.path
	if not ($executable | str starts-with '/') or ($executable | path basename) != 'tangram' {
		error make { msg: $"ExecStart for ($unit) must name the absolute path to tangram" }
	}
	{ executable: $executable, unit: $unit }
}
