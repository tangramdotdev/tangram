"""Capture a command's output through a foreground controlling terminal."""

import argparse
import errno
import os
import pty
import select
import signal
import sys
import termios


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--line", action="append", default=[])
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    pid, terminal = pty.fork()
    if pid == 0:
        termios.tcsetwinsize(0, (24, 80))
        os.execvp(args.command[0], args.command)
    output = bytearray()
    cursor = 0
    prompt = False
    finished = False
    try:
        while True:
            readable, _, _ = select.select([terminal], [], [], 20)
            if not readable:
                raise AssertionError(f"the command stopped producing output: {output!r}")
            try:
                chunk = os.read(terminal, 65536)
            except OSError as error:
                if error.errno != errno.EIO:
                    raise
                break
            if not chunk:
                break
            output.extend(chunk)

            # Answer cursor position queries and send one line per REPL prompt.
            if not args.line:
                continue
            if b"\x1b[6n" in output[cursor:]:
                os.write(terminal, b"\x1b[1;1R")
                cursor = len(output)
                prompt = True
            if prompt and b"> " in output[cursor:]:
                os.write(terminal, args.line.pop(0).encode() + b"\r")
                cursor = len(output)
                prompt = False
        _, status = os.waitpid(pid, 0)
        finished = True
        sys.stdout.buffer.write(output)
        return os.waitstatus_to_exitcode(status)
    finally:
        if not finished:
            os.killpg(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
        os.close(terminal)


if __name__ == "__main__":
    sys.exit(main())
