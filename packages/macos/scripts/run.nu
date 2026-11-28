#!/usr/bin/env nu

def main [
	--tangram: path # A prebuilt tangram executable to embed instead of building one with Cargo.
	--vfs-provider: path # A prebuilt libtangram_vfs_provider.a to link instead of building one with Cargo.
	--release
] {
	let app_name = if $release { "Tangram" } else { "Tangram Dev" }
	let installed_app = ($env.HOME | path join "Applications" $"($app_name).app")
	let release_args = if $release { ["--release"] } else { [] }
	let tangram_args = if $tangram != null { ["--tangram" ($tangram | path expand)] } else { [] }
	let vfs_provider_args = if $vfs_provider != null { ["--vfs-provider" ($vfs_provider | path expand)] } else { [] }
	let install_args = [...$release_args ...$tangram_args ...$vfs_provider_args]

	^nu ($env.FILE_PWD | path join "install.nu") ...$install_args

	try {
		osascript -e $"tell application \"($app_name)\" to quit"
	}
	^open -n $installed_app
	# Stream the extension's log so its os_log output is visible (Ctrl-C to stop).
	^log stream --predicate 'subsystem == "tangram.fskit"' --level info
}
