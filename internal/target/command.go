package target

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/chhoumann/rouse/internal/diagnostic"
)

// runCommand runs cmd in a process group of its own, feeds it stdin, and copies
// what it prints to out. When the context of cmd ends, the whole group is
// killed. It returns once cmd itself has exited. A background process that cmd
// leaves behind may still hold its pipes, so nothing waits for them to close.
func runCommand(cmd *exec.Cmd, stdin []byte, out io.Writer) error {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	r, w, err := os.Pipe()
	if err != nil {
		in.Close()
		return err
	}
	defer r.Close()
	cmd.Stdout, cmd.Stderr = w, w
	err = cmd.Start()
	w.Close()
	if err != nil {
		return err
	}
	wrote, read := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(wrote)
		in.Write(stdin) // A command need not read its stdin. Its exit code decides.
		in.Close()
	}()
	go func() {
		defer close(read)
		io.Copy(out, r)
	}()
	err = cmd.Wait() // Also closes in, which ends a write nobody reads.
	<-wrote
	r.SetReadDeadline(time.Now())
	<-read
	r.SetReadDeadline(time.Time{})
	drainPipe(r, out)
	return err
}

// drainPipe copies what r holds right now, which is all that a process that has
// exited can have left in it.
func drainPipe(r *os.File, out io.Writer) {
	conn, err := r.SyscallConn()
	if err != nil {
		return
	}
	conn.Read(func(fd uintptr) bool {
		buf := make([]byte, 32<<10)
		// A pipe holds 16 pages. The bound matters when a process left behind
		// keeps writing.
		for left := 16 * os.Getpagesize(); left > 0; {
			n, err := syscall.Read(int(fd), buf)
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			if n <= 0 {
				break
			}
			out.Write(buf[:n])
			left -= n
		}
		return true
	})
}

// maxArgString is the longest argument or KEY=value to pass to a command. Linux
// allows MAX_ARG_STRLEN, 32 pages, with the NUL that ends the string. Elsewhere
// only the total is limited, to 1 MiB on macOS, and the size that Linux allows
// with 4 KiB pages leaves room for all of them.
func maxArgString() int {
	if runtime.GOOS == "linux" {
		return 32*os.Getpagesize() - 1
	}
	return 128<<10 - 1
}

// fitEnv cuts the value of kv, a KEY=value, to fit in limit bytes. It reports
// false if not even the key fits.
func fitEnv(kv string, limit int) (string, bool) {
	if len(kv) <= limit {
		return kv, true
	}
	end := limit - len(diagnostic.Truncated)
	if strings.IndexByte(kv, '=') >= end {
		return "", false
	}
	for range utf8.UTFMax - 1 {
		if utf8.RuneStart(kv[end]) {
			break
		}
		end--
	}
	return kv[:end] + diagnostic.Truncated, true
}
