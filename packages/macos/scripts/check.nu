#!/usr/bin/env nu

use ./identifiers.nu

def main [
	--bootstrap # Build with Cargo alone, instead of compiling the dependencies in sandboxes with the rustc proxy, which requires a running server.
] {
	let root = ($env.FILE_PWD | path dirname | path dirname | path dirname)
	let path = ($root | path join "packages/macos")
	let app_path = ($path | path join "build/Check/Debug/Tangram Dev.app")
	let derived_data_path = ($path | path join "build/CheckDerivedData")
	let project = ($path | path join "Tangram.xcodeproj")
	let result_bundle_path = ($path | path join "build/TangramCheck.xcresult")
	let source_path = ($root | path join "target/debug/tangram")
	let doctor = ($root | path join "packages/macos/scripts/doctor.nu")

	cd $root
	^nu $doctor

	$env.TANGRAM_DEVELOPMENT_TEAM = (identifiers).development_team

	let build_args = ['build', '-p', 'tangram_cli', '-p', 'tangram_vfs_provider']
	if $bootstrap {
		cargo ...$build_args
	} else {
		tg run --build ./build.tg.ts#dev -- cargo ...$build_args
	}
	^xcodegen generate --spec ($path | path join "project.yml")

	let arch = (^uname -m | str trim)
	rm -rf $result_bundle_path
	rm -rf $app_path
	(
		xcodebuild
			-configuration Debug
			-derivedDataPath $derived_data_path
			-destination $"platform=macOS,arch=($arch)"
			-project $project
			-quiet
			-resultBundlePath $result_bundle_path
			-scheme Tangram
			-showBuildTimingSummary
			$"ARCHS=($arch)"
			CODE_SIGNING_ALLOWED=NO
			ONLY_ACTIVE_ARCH=YES
			SYMROOT=($path | path join "build/Check")
			$"TANGRAM_EXECUTABLE_PATH=($source_path)"
			build
	)

	let executable_path = ($app_path | path join "Contents/Helpers/tangram")
	if not ($executable_path | path exists) {
		error make { msg: "the unsigned app does not contain the tangram executable" }
	}
	print $"the unsigned macOS app compiled successfully at ($app_path)"
}
