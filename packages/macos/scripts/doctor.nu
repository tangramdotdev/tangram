#!/usr/bin/env nu

use ./identifiers.nu

const macos_path = path self '..'

def require-command [command: string, help: string] {
	if (which $command | is-empty) {
		error make {
			msg: $"($command) is not installed"
			help: $help
		}
	}
}

def main [
	--bootstrap # Skip the check of the secrets, because a release without a Tangram server reads the keys from the key bucket.
	--prebuilt # Skip the Rust toolchain check, because the tangram executable and the VFS provider library are already built.
	--signing
	--release # Check the secrets that hold the Developer ID identity and the App Store Connect API key, and the Developer ID provisioning profile of the file system extension, instead of a development identity.
] {
	if $nu.os-info.name != "macos" {
		error make { msg: "the macOS app can only be built on macOS" }
	}

	if not $prebuilt {
		require-command cargo "Install Rust with rustup."
	}
	require-command security "Install macOS."
	require-command xcode-select "Install Xcode from the App Store."
	require-command xcodebuild "Install Xcode from the App Store."
	require-command xcodegen "Install XcodeGen with `brew install xcodegen`."
	require-command xcrun "Install Xcode from the App Store."

	let selected_toolchain = (^xcode-select -p | complete)
	if $selected_toolchain.exit_code != 0 {
		error make {
			msg: "an Xcode command line toolchain is not selected"
			help: "Run `sudo xcode-select --switch /Applications/Xcode.app/Contents/Developer`."
		}
	}
	let developer_directory = ($selected_toolchain.stdout | str trim)
	if not ($developer_directory | str contains ".app/Contents/Developer") {
		error make {
			msg: "the selected command line toolchain is not a complete Xcode installation"
			help: "Run `sudo xcode-select --switch /Applications/Xcode.app/Contents/Developer`."
		}
	}

	if $signing {
		let identities = (^security find-identity -v -p codesigning | complete)
		if $identities.exit_code != 0 or not ($identities.stdout | str contains "Apple Development") {
			error make {
				msg: "an Apple Development signing identity is not available"
				help: "Sign in to the Tangram Apple Developer account in Xcode and create an Apple Development certificate."
			}
		}
	}

	if $release {
		let profile = ($macos_path | path join 'profiles' $'((identifiers).fskit_bundle_id.release).provisionprofile')
		if not ($profile | path exists) {
			error make {
				msg: $"the Developer ID provisioning profile of the file system extension is missing at ($profile)"
				help: "Create a Developer ID provisioning profile for the extension's bundle identifier with the FSKit Module capability, and commit it there."
			}
		}
		let secrets = if $bootstrap { [] } else { [release/developer-id release/app-store-connect-key release/app-store-connect-key-ids] }
		for secret in $secrets {
			let output = (^tg secret get --local $secret | complete)
			if $output.exit_code != 0 {
				error make {
					msg: $"the secret `($secret)` is missing"
					help: "Run `tg run ./packages/release#keys`."
				}
			}
		}
	}

	let workflow = if $release {
		"release builds"
	} else if $signing {
		"signed development builds"
	} else {
		"unsigned checks"
	}
	print $"the macOS toolchain is ready for ($workflow)"
}
