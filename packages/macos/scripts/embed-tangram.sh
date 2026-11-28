#!/bin/sh

set -eu

if [ -z "${TANGRAM_EXECUTABLE_PATH:-}" ]; then
	echo "error: the path of the tangram executable is not set" >&2
	exit 1
fi

if [ ! -x "$TANGRAM_EXECUTABLE_PATH" ]; then
	echo "error: the tangram executable was not found at $TANGRAM_EXECUTABLE_PATH" >&2
	exit 1
fi

destination="$TARGET_BUILD_DIR/$CONTENTS_FOLDER_PATH/Helpers/tangram"
mkdir -p "$(dirname "$destination")"
cp "$TANGRAM_EXECUTABLE_PATH" "$destination"
chmod +x "$destination"

if [ "${CODE_SIGNING_ALLOWED:-NO}" = "YES" ]; then
	if [ -z "${EXPANDED_CODE_SIGN_IDENTITY:-}" ]; then
		echo "error: a signing identity was not selected for the tangram executable" >&2
		exit 1
	fi
	/usr/bin/codesign \
		--force \
		--options runtime \
		--entitlements "$SRCROOT/Tangram/Resources/TangramExecutable.entitlements" \
		--sign "$EXPANDED_CODE_SIGN_IDENTITY" \
		"$destination"
fi
