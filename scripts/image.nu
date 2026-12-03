#!/usr/bin/env nu

const repository_path = path self '../'

# Build the CLI with Cargo on the host and replace the executable of an existing container image with it.
def main [
	--base: string = 'ghcr.io/tangramdotdev/tangram@sha256:437ca6c080c8d5549e911484ec216610394d611b1816b1916ad7d89813dffe87' # The image whose executable to replace, which supplies the libraries in /lib and the other programs.
	--push # Push the image by digest and print its reference.
	--repository: string = 'ghcr.io/tangramdotdev/tangram' # The repository to push the image to.
] {
	# Build the CLI.
	cd $repository_path
	cargo build --release --all-features --package tangram_cli --bin tangram
	let target_path = cargo metadata --format-version 1 --no-deps | from json | get target_directory
	let source_path = $target_path | path join release tangram

	# Create the build context with the executable, which gets the image's library path, and libcap-ng, which the image lacks.
	let context_path = mktemp --directory
	let binary_path = $context_path | path join tangram
	let library_path = $context_path | path join libcap-ng.so.0
	^install -m 555 $source_path $binary_path
	patchelf --set-rpath /lib $binary_path
	^install -m 555 /usr/lib/libcap-ng.so.0.0.0 $library_path
	$"FROM ($base)\nCOPY libcap-ng.so.0 /lib/libcap-ng.so.0\nCOPY tangram /bin/tangram\n" | save ($context_path | path join Dockerfile)

	# Build the image without a tag, and check that the executable loads its libraries and runs in it.
	let id_path = $context_path | path join id
	docker build --platform linux/amd64 --iidfile $id_path $context_path
	let id = open $id_path | str trim
	docker run --rm --entrypoint /lib/ld-linux-x86-64.so.2 $id --list /bin/tangram
	docker run --rm $id --version

	# Print the image's ID unless it is pushed.
	if not $push {
		rm -rf $context_path
		print $id
		return
	}

	# Create a container builder, because the docker driver cannot push by digest.
	let builder = 'digestpush'
	if (do { docker buildx inspect $builder } | complete | get exit_code) != 0 {
		docker buildx create --name $builder --driver docker-container
	}

	# Push the image by digest, and check that every layer extracts.
	let metadata_path = $context_path | path join metadata.json
	docker buildx build --builder $builder --platform linux/amd64 --provenance=false --output $"type=image,name=($repository),push-by-digest=true,push=true,oci-mediatypes=false" --metadata-file $metadata_path $context_path
	let digest = open $metadata_path | get 'containerimage.digest'
	crane export $"($repository)@($digest)" - | tar -t | ignore
	rm -rf $context_path
	print $"($repository)@($digest)"
}
