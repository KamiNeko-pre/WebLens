package luaprocess

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

type linuxChildIsolation struct {
	pid         int
	statm       string
	memoryBytes uint64
	stop, done  chan struct{}
	closeOnce   sync.Once
	failure     atomic.Pointer[error]
}

func prepareChildCmd(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		if err := cmd.Process.Signal(syscall.Signal(0)); err != nil {
			return err
		}
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
}

func killProcessTree(cmd *exec.Cmd) {
	if cmd != nil && cmd.Process != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
}

func isolateChild(process *os.Process, memoryBytes uint64) (childIsolation, error) {
	g := &linuxChildIsolation{
		pid: process.Pid, statm: fmt.Sprintf("/proc/%d/statm", process.Pid),
		memoryBytes: memoryBytes, stop: make(chan struct{}), done: make(chan struct{}),
	}
	if _, err := g.residentBytes(); err != nil {
		return nil, err
	}
	go g.watch()
	return g, nil
}

func (g *linuxChildIsolation) residentBytes() (uint64, error) {
	data, err := os.ReadFile(g.statm)
	if err != nil {
		return 0, err
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, fmt.Errorf("invalid child RSS accounting")
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	pageSize := uint64(os.Getpagesize())
	if err != nil || pages > ^uint64(0)/pageSize {
		return 0, fmt.Errorf("invalid child resident page count")
	}
	return pages * pageSize, nil
}

func (g *linuxChildIsolation) watch() {
	defer close(g.done)
	ticker := time.NewTicker(75 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-g.stop:
			return
		case <-ticker.C:
			rss, err := g.residentBytes()
			if errors.Is(err, os.ErrNotExist) {
				return
			}
			if err == nil && rss <= g.memoryBytes {
				continue
			}
			if err == nil {
				err = fmt.Errorf("%w (RSS %d bytes, limit %d bytes)", errChildMemoryBudget, rss, g.memoryBytes)
			}
			g.failure.Store(&err)
			_ = syscall.Kill(-g.pid, syscall.SIGKILL)
			return
		}
	}
}

func (g *linuxChildIsolation) Wait(cmd *exec.Cmd) error {
	// Observe the exit without reaping the PID. The watchdog only signals the
	// process group while Linux still reserves that PID for this child.
	var exit unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PID, g.pid, &exit, unix.WEXITED|unix.WNOWAIT, nil)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil && !errors.Is(err, syscall.ECHILD) {
			killProcessTree(cmd)
		}
		break
	}
	g.Close()
	return cmd.Wait()
}

func (g *linuxChildIsolation) Close() {
	g.closeOnce.Do(func() {
		close(g.stop)
		<-g.done
	})
}

func (g *linuxChildIsolation) Err() error {
	if err := g.failure.Load(); err != nil {
		return *err
	}
	return nil
}
