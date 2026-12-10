#!/usr/bin/env nu

const repository_path = path self '../'

# Build the CLI with Cargo on the host and replace the executable of an existing container image with it.
def main [
	--base: string = 'ghcr.io/tangramdotdev/tangram@sha256:437ca6c080c8d5549e911484ec216610394d611b1816b1916ad7d89813dffe87' # The image whose executable to replace, which supplies the libraries in /lib and the other programs.
	--bootstrap # Build with Cargo alone, instead of compiling the dependencies in sandboxes with the rustc proxy, which requires a running server.
	--push # Push the image and print its reference by digest.
	--repository: string = 'ghcr.io/tangramdotdev/tangram' # The repository of the image.
	--tag: string = 'cargo' # The tag of the image.
] {
	# Build the CLI.
	cd $repository_path
	let build_args = ['build', '--release', '--all-features', '--package', 'tangram_cli', '--bin', 'tangram']
	if $bootstrap {
		cargo ...$build_args
	} else {
		tg run --build ./build.tg.ts#run -- ...$build_args
	}
	let target_path = cargo metadata --format-version 1 --no-deps | from json | get target_directory
	let source_path = $target_path | path join release tangram

	# Create the build context with the executable, which gets the image's library path, and libcap-ng, which the image lacks.
	let context_path = mktemp --directory
	let binary_path = $context_path | path join tangram
	let library_path = $context_path | path join libcap-ng.so.0
	^install -m 755 $source_path $binary_path
	patchelf --set-rpath /lib $binary_path
	chmod 555 $binary_path
	^install -m 555 /usr/lib/libcap-ng.so.0.0.0 $library_path
	$"FROM ($base)\nCOPY libcap-ng.so.0 /lib/libcap-ng.so.0\nCOPY tangram /bin/tangram\n" | save ($context_path | path join Dockerfile)

	# Build the image, and check that the executable loads its libraries and runs in it.
	let image = $"($repository):($tag)"
	docker build --platform linux/amd64 --tag $image $context_path
	rm -rf $context_path
	docker run --rm --entrypoint /lib/ld-linux-x86-64.so.2 $image --list /bin/tangram
	docker run --rm $image --version

	# Print the image's tag unless it is pushed.
	if not $push {
		print $image
		return
	}

	# Push the image, and check that every layer extracts.
	docker push $image
	let reference = docker inspect --format '{{index .RepoDigests 0}}' $image | str trim
	crane export $reference - | tar -t | ignore
	print $reference
}
