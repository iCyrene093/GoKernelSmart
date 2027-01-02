// Package filewatch notices when files change.
package filewatch

import (
	"os"
	"sync"
	"time"

	"github.com/metacubex/fswatch"
	"golang.org/x/exp/slices"
)

// Interval is how often the files are looked at without being told of a change.
const Interval = time.Minute

// settleTime is how long files must stay the same after a change that nothing told of. They
// might not be complete yet.
const settleTime = time.Second

// Watcher calls a function after its files changed. The events of the system make it do so at
// once, but there are none for many changes: when a directory or a symbolic link on the way to a
// file was replaced, when a file is in a directory above the one of another, or for a network
// file system. And the system may have no events left to give at all.
type Watcher struct {
	paths    []string
	reload   func() bool
	interval time.Duration
	settle   time.Duration
	events   *fswatch.Watcher // nil without events

	checking sync.Mutex    // held during reload
	seen     []os.FileInfo // when reload read them
	changing []os.FileInfo // at the last look, if different

	access sync.Mutex
	timer  *time.Timer
	closed bool
}

// New starts to watch files, the paths are absolute. When reload returns false it is called
// again after Interval, even without another change. Calls don't overlap.
func New(reload func() bool, paths ...string) *Watcher {
	return newWatcher(reload, Interval, settleTime, paths)
}

func newWatcher(reload func() bool, interval, settle time.Duration, paths []string) *Watcher {
	w := &Watcher{paths: paths, reload: reload, interval: interval, settle: settle}
	w.seen = w.stat()
	w.access.Lock()
	defer w.access.Unlock()
	w.timer = time.AfterFunc(interval, w.poll)
	events, err := fswatch.NewWatcher(fswatch.Options{Path: paths, Callback: func(string) { w.check(true) }})
	if err == nil && events.Start() == nil {
		w.events = events
	}
	return w
}

func (w *Watcher) stat() (files []os.FileInfo) {
	for _, path := range w.paths {
		file, _ := os.Stat(path)
		files = append(files, file)
	}
	return files
}

func (w *Watcher) poll() {
	delay := w.interval
	if w.check(false) {
		delay = w.settle
	}
	w.access.Lock()
	defer w.access.Unlock()
	if !w.closed {
		w.timer.Reset(delay)
	}
}

func (w *Watcher) isClosed() bool {
	w.access.Lock()
	defer w.access.Unlock()
	return w.closed
}

// check returns whether it should be called again soon.
func (w *Watcher) check(told bool) (soon bool) {
	w.checking.Lock()
	defer w.checking.Unlock()
	if w.isClosed() {
		return false
	}
	files := w.stat() // before it reads them
	if !told {
		if sameFiles(files, w.seen) {
			return false
		}
		if !sameFiles(files, w.changing) {
			w.changing = files
			return true
		}
		if slices.Contains(files, nil) {
			return false // there again later, hopefully
		}
	}
	w.seen, w.changing = files, files
	if !w.reload() {
		w.seen = nil
	}
	return false
}

func sameFiles(files, seen []os.FileInfo) bool {
	if len(files) != len(seen) {
		return false
	}
	for i, file := range files {
		if last := seen[i]; file == nil || last == nil {
			if file != last {
				return false
			}
		} else if !os.SameFile(file, last) || !file.ModTime().Equal(last.ModTime()) || file.Size() != last.Size() {
			return false
		}
	}
	return true
}

// Close doesn't wait for a reload in progress, reload may call it.
func (w *Watcher) Close() error {
	w.access.Lock()
	defer w.access.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	w.timer.Stop()
	if w.events != nil {
		return w.events.Close()
	}
	return nil
}
