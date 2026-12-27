use test.nu *

# Keep an open store file and resume a lookup issued while the io_uring worker is offline.
export def --env vfs [root: bool] {
	if not (fuse_io_uring_available) {
		skip_test 'this test requires FUSE over io_uring'
	}

	let passthrough = if $root { "required" } else { "auto" }
	let local = server spawn --root=$root --config {
		runner: { sandbox_pool_size: 0 }
		vfs: { kind: fuse, io: io_uring, passthrough: $passthrough }
	}
	let directory = mktemp --directory
	let ready = $directory | path join ready
	let release = $directory | path join release
	mkfifo $ready $release
	if $root {
		chmod 755 $directory
		chmod 666 $ready $release
	}
	let source = mktemp --directory
	python3 -c 'import sys
with open(sys.argv[1],"wb") as file:
    file.write(b"first")
    file.seek(4194304)
    file.write(b"last")' ($source | path join input)
	"second" | save ($source | path join other)
	let input = tg checkin $source | referent node
	let mounts = [/usr /lib /lib64 /bin] | where { path exists } | each {|path| [--mount $'($path | path expand):($path),ro'] } | flatten
	let sandbox = tg sandbox create --wait --no-ttl --mount $'($directory):/mnt,rw' ...$mounts | referent node
	let script = '
import os, sys
def checkpoint(value):
    with open("/mnt/ready","w") as ready:
        print(value,file=ready)
    with open("/mnt/release") as release:
        release.read()
with open("/opt/tangram/store/"+sys.argv[1]+"/input","rb",buffering=0) as file:
    checkpoint(file.read(5).decode())
    with open("/opt/tangram/store/"+sys.argv[1]+"/other") as other:
        value = other.read()
    checkpoint(value)
    checkpoint(os.pread(file.fileno(),4,4194304).decode())
    print("done")
'
	let process = tg spawn $'--sandbox=($sandbox)' --executable /usr/bin/python3 -a -c -a $script -A $input | referent node
	assert equal (timeout 30s cat $ready) first
	let package = artifact { tangram.ts: 'export default function () { return "hello"; }' }
	success (tg check $package | complete)
	restart $local $root
	timeout 30s sh -c 'echo go > "$1"' _ $release
	let local = server start $local
	assert equal (timeout 30s cat $ready) second
	restart $local $root
	timeout 30s sh -c 'echo go > "$1"' _ $release
	# With passthrough the already open file remains readable without a runner.
	if $root {
		assert equal (timeout 30s cat $ready) last
	}
	let local = server start $local
	if not $root {
		assert equal (timeout 30s cat $ready) last
	}
	timeout 30s sh -c 'echo go > "$1"' _ $release
	assert equal (timeout 30s tg wait $process | from json | get exit) 0
	assert equal (tg log $process) done
	tg sandbox destroy --wait $sandbox
}

# A published port keeps accepting connections and an existing connection carries data during a runner update.
export def --env network [root: bool] {
	if $nu.os-info.name != 'linux' {
		skip_test 'this test requires Linux network namespaces'
	}

	let vfs = if (fuse_io_uring_available) { { kind: fuse, io: io_uring } } else { false }
	let local = server spawn --root=$root --config { runner: { sandbox_pool_size: 0 }, vfs: $vfs }
	let directory = mktemp --directory
	let ready = $directory | path join ready
	let release = $directory | path join release
	mkfifo $ready $release
	let mounts = [/usr /lib /lib64 /bin] | where { path exists } | each {|path| [--mount $'($path | path expand):($path),ro'] } | flatten
	let sandbox = tg sandbox create --wait --no-ttl --network --port 127.0.0.1::8080 ...$mounts | referent node
	let script = '
import socket
with socket.create_server(("0.0.0.0",8080)) as listener:
    print("ready", flush=True)
    with listener.accept()[0] as client:
        for i in range(4):
            client.sendall(client.recv(1))
            with listener.accept()[0] as other:
                other.sendall(other.recv(1))
'
	let process = tg spawn $'--sandbox=($sandbox)' --executable /usr/bin/python3 -- -c $script | referent node
	assert equal (timeout 30s tg log --no-timeout --length 6 $process) ready
	let port = tg sandbox get $sandbox | from json | get network.ports.0 | split row ':' | get 1
	let job = job spawn {
		let id = job id
		let client = '
import socket, sys
target = ("127.0.0.1", int(sys.argv[1]))
with socket.create_connection(target, timeout=10) as connection:
    for i in range(4):
        if i:
            with open(sys.argv[3]) as release:
                release.read()
        data = bytes([i])
        connection.sendall(data)
        assert connection.recv(1) == data
        with socket.create_connection(target, timeout=10) as other:
            other.sendall(data)
            assert other.recv(1) == data
        with open(sys.argv[2],"w") as ready:
            print(i, file=ready)
'
		timeout 90s python3 -c $client $port $ready $release | complete | job send --tag $id 0
	}
	assert equal (timeout 30s cat $ready) '0'
	restart $local $root
	timeout 30s sh -c 'echo go > "$1"' _ $release
	assert equal (timeout 30s cat $ready) '1'
	let local = server start $local
	let other = tg sandbox create --wait --no-ttl --network --port 127.0.0.1::8080 | referent node
	timeout 30s sh -c 'echo go > "$1"' _ $release
	assert equal (timeout 30s cat $ready) '2'
	restart $local $root
	let local = server start $local
	timeout 30s sh -c 'echo go > "$1"' _ $release
	assert equal (timeout 30s cat $ready) '3'
	success (job recv --tag $job --timeout 30sec)
	assert equal (timeout 30s tg wait $process | from json | get exit) 0
	tg sandbox destroy --wait $sandbox
	tg sandbox destroy --wait $other
}

def restart [local: record, root: bool] {
	if $root {
		let pid = server_pid $local.directory
		sudo -n kill -USR1 $pid
		wait_for_exit --timeout 30sec $pid
	} else {
		^kill -USR1 $local.pid
		wait_for_exit --timeout 30sec $local.pid
	}
}
