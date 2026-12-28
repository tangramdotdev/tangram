#!/usr/bin/env nu

use std/util 'path add'

const repository_path = path self '../../'

# Build Tangram and the test runner, then run the CLI tests with the runner in packages/tests/packages/runner.
def main [
	--accept (-a) # Accept all new and updated snapshots.
	--bootstrap # Use the caller’s environment when invoked through Tangram.
	--clean # Clean up leftover test resources from FoundationDB, PostgreSQL, and ScyllaDB.
	--cpus: int # Limit the build and the tests to this many CPUs, which also sets the default number of jobs. This requires Linux.
	--jobs (-j): int # The number of concurrent tests to run.
	--memory: filesize # Limit the memory of the build and the tests, without swap. This requires Linux.
	--no-app # Skip the macOS app build, installation, and tests that require FSKit.
	--preserve-failing-temps # Keep the temporary directories for failed tests.
	--preserve-temps # Keep the temporary directories.
	--no-capture # Do not capture the output of each test. This sets --jobs to 1.
	--no-progress-details # Show only the aggregate progress bar, without listing running tests.
	--offline # Skip tests which require network access.
	--print-passing-test-output # Print the output of passing tests.
	--quickjs # Use QuickJS as the JavaScript engine.
	--release # Use a release build of tangram. Some bugs are only observable in release mode.
	--review (-r) # Review snapshots.
	--sandbox # Run each test in a Tangram sandbox, using the tangram on the path before the build's binaries are added to it. This requires Linux.
	--sandbox-tangram: path # Run each test in a Tangram sandbox, using the tangram executable at this path. This requires Linux.
	--stress # Run the matching tests repeatedly until one fails.
	--stress-count: int # Run the matching tests this many times, then stop. Implies --stress.
	--tangram-path: path # Path to a prebuilt tangram binary to use instead of cargo build.
	--timeout: duration = 1min # The timeout for each test.
	--turso # Use Turso for the server database.
	...filters: string # Filter tests.
] {
	# Validate the flags that affect the build.
	if $release and $tangram_path != null {
		error make { msg: '--release may not be combined with --tangram-path' }
	}
	if $tangram_path != null and not ($tangram_path | path exists) {
		error make { msg: $'--tangram-path does not exist: ($tangram_path)' }
	}

	# Find the tangram that runs the sandboxes before the build's binaries are added to the path.
	let sandbox_tangram = if $sandbox_tangram != null {
		$sandbox_tangram | path expand
	} else if $sandbox {
		let path = which tangram | where type == external | get --optional 0.path
		if $path == null {
			error make { msg: '--sandbox requires tangram on the path, or --sandbox-tangram' }
		}
		$path
	} else {
		null
	}

	# Run the build and the tests in a scope with the requested limits, which every server and sandbox that the tests start inherits.
	let limit = limit_command $cpus $memory
	if $cpus != null {
		$env.CARGO_BUILD_JOBS = $cpus | into string
	}
	let jobs = $jobs | default $cpus

	# Determine which language clients the selected tests require.
	let filter = if ($filters | is-empty) {
		'.*'
	} else {
		$filters | each { '(' + $in + ')' } | str join '|'
	}
	let tests_path = $repository_path | path join 'packages/tests/tests'
	let names = if $clean { [] } else {
		fd -e nu -p $filter $tests_path | lines | each { |path| $path | path relative-to $tests_path }
	}
	let node = $names | any { |name| $name | str starts-with 'node/' }
	let python = $names | any { |name| $name | str starts-with 'python/' }

	# Build the test runner with Tangram in one Cargo invocation, and add both to the path. With --tangram-path, use the prebuilt binary instead.
	let profile = if $release { 'release' } else { 'debug' }
	let profile_args = if $release { ['--release'] } else { [] }
	let packages = ['--package' 'tangram_tests_runner' '--package' 'tangram_tests_supervisor' '--package' 'tangram_scylla_client']
	let packages = if $node { $packages | append ['--package' 'tangram_javascript_native'] } else { $packages }
	let fskit = $nu.os-info.name == 'macos' and not $no_app and not $clean
	let packages = if $fskit { $packages | append ['--package' 'tangram_vfs_provider'] } else { $packages }
	let target_path = $env.CARGO_TARGET_DIR? | default ($repository_path | path join 'target') | path join $profile
	let path = $env.PATH
	if $tangram_path != null {
		run_limited $limit [cargo build ...$profile_args ...$packages]
		let tangram_path = $tangram_path | path expand
		let bin_path = $repository_path | path join 'target/test-bin'
		mkdir $bin_path
		ln -sf $tangram_path ($bin_path | path join 'tangram')
		ln -sf $tangram_path ($bin_path | path join 'tg')
		ln -sf $tangram_path ($bin_path | path join 'tgx')
		path add $target_path
		path add $bin_path
	} else {
		run_limited $limit [cargo build ...$profile_args --all-features --package tangram_cli ...$packages]
		ln -sf tangram ($target_path | path join 'tg')
		ln -sf tangram ($target_path | path join 'tgx')
		path add $target_path
	}

	# Clean up the leftover test resources.
	if $clean {
		exec tangram_tests_runner clean
	}

	# Install the development extension with the test run's Rust artifacts, including for release tests.
	let fskit_args = if $fskit {
		tangram_tests_runner clean --fskit-only
		let executable = $tangram_path | default ($target_path | path join 'tangram')
		let provider = $target_path | path join 'libtangram_vfs_provider.a'
		^nu packages/macos/scripts/build.nu --incremental --tangram $executable --vfs-provider $provider

		# Record the signed extension's UUID before replacing the installed app.
		let extension = 'Tangram Dev.app/Contents/Extensions/TangramFSKit.appex/Contents/MacOS/TangramFSKit'
		let built = $repository_path | path join 'packages/macos/build/Debug' $extension
		let uuid = extension_uuid $built
		^nu packages/macos/scripts/install.nu --incremental --no-build
		let installed = $env.HOME | path join 'Applications' $extension
		if (extension_uuid $installed) != $uuid {
			error make { msg: 'the installed FSKit extension does not match the test build' }
		}
		['--fskit-uuid' $uuid]
	} else {
		[]
	}

	# Homebrew installs GNU timeout as gtimeout.
	if $nu.os-info.name == 'macos' and (which timeout | is-empty) and (which gtimeout | is-not-empty) {
		let tools = $target_path | path join 'test-tools'
		mkdir $tools
		ln -sf (which gtimeout | first | get path) ($tools | path join 'timeout')
		path add $tools
	}

	# Build the Node.js client with the tangram that was on the path before the build's binaries were added to it.
	let bootstrap_args = if $bootstrap { ['--bootstrap'] } else { [] }
	if $node {
		let client_build_args = if $tangram_path == null { ['--skip-extension-build'] } else { [] }
		with-env { PATH: $path } { ^node packages/clients/javascript/build.ts --profile $profile ...$client_build_args ...$bootstrap_args }
	}

	# Build the Python client with an installed Python 3.12 or later.
	if $python {
		let python_executable = $env.TANGRAM_PYTHON? | default 'python3'
		with-env { PATH: $path } { ^$python_executable packages/clients/python/build.py --profile $profile ...$bootstrap_args }
		path add ($repository_path | path join '.venv/bin')
	}

	# Run the tests.
	let args = [
		(if $accept { ['--accept'] } else { [] })
		$fskit_args
		(if $jobs != null { ['--jobs' ($jobs | into string)] } else { [] })
		(if $no_capture { ['--no-capture'] } else { [] })
		(if $no_progress_details { ['--no-progress-details'] } else { [] })
		(if $offline { ['--offline'] } else { [] })
		(if $preserve_failing_temps { ['--preserve-failing-temps'] } else { [] })
		(if $preserve_temps { ['--preserve-temps'] } else { [] })
		(if $print_passing_test_output { ['--print-passing-test-output'] } else { [] })
		(if $quickjs { ['--quickjs'] } else { [] })
		(if $review { ['--review'] } else { [] })
		(if $sandbox_tangram != null { ['--sandbox' $sandbox_tangram] } else { [] })
		(if $stress { ['--stress'] } else { [] })
		(if $stress_count != null { ['--stress-count' ($stress_count | into string)] } else { [] })
		['--timeout' ($timeout / 1sec | math ceil | into string)]
		(if $turso { ['--turso'] } else { [] })
		['--']
		$filters
	] | flatten
	let command = [...$limit tangram_tests_runner run ...$args]
	exec ($command | first) ...($command | skip 1)
}

def extension_uuid [executable: path] {
	^xcrun dwarfdump --uuid $executable | parse 'UUID: {uuid} ({arch}) {path}' | get 0.uuid
}

# Run a command with a limit command prefix.
def run_limited [limit: list<string>, command: list<string>] {
	let command = [...$limit ...$command]
	run-external ($command | first) ...($command | skip 1)
}

# Get the command prefix that runs a command in a systemd user scope limited to a number of CPUs and an amount of memory without swap, or an empty prefix without limits.
def limit_command [cpus?: int, memory?: filesize] {
	if $cpus == null and $memory == null {
		return []
	}
	if $nu.os-info.name != 'linux' {
		error make { msg: '--cpus and --memory require Linux' }
	}
	if $cpus != null and $cpus < 1 {
		error make { msg: '--cpus must be at least one' }
	}
	let properties = [
		['-p' 'Delegate=yes']
		(if $cpus != null { ['-p' $'CPUQuota=($cpus * 100)%'] } else { [] })
		(if $memory != null { ['-p' $'MemoryMax=($memory | into int)' '-p' 'MemorySwapMax=0'] } else { [] })
	] | flatten
	[systemd-run --user --scope --quiet ...$properties --]
}
