package route

import (
	"bytes"
	"encoding/json"
	"math"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/metacubex/mihomo/tunnel/statistic"

	"github.com/metacubex/chi"
	"github.com/metacubex/chi/render"
	"github.com/metacubex/http"
)

func connectionRouter() http.Handler {
	r := chi.NewRouter()
	r.Get("/", getConnections)
	r.Delete("/", closeAllConnections)
	r.Delete("/{id}", closeConnection)
	r.Delete("/smart/{id}", setSmartBlock)
	return r
}

func getConnections(w http.ResponseWriter, r *http.Request) {
	isWebSocket := r.Header.Get("Upgrade") == "websocket"
	intervalStr := r.URL.Query().Get("interval")
	if !isWebSocket && intervalStr == "" {
		snapshot := statistic.DefaultManager.Snapshot()
		render.JSON(w, r, snapshot)
		return
	}

	interval := time.Second
	if intervalStr != "" {
		ms, err := strconv.ParseInt(intervalStr, 10, 64)
		if err != nil || ms <= 0 || ms > int64(math.MaxInt64/time.Millisecond) {
			render.Status(r, http.StatusBadRequest)
			render.JSON(w, r, ErrBadRequest)
			return
		}
		interval = time.Duration(ms) * time.Millisecond
	}

	var conn net.Conn
	if isWebSocket {
		var err error
		conn, _, err = wsUpgrade(r, w)
		if err != nil {
			return
		}
		defer conn.Close()
	} else {
		w.Header().Set("Content-Type", "application/json")
	}

	buf := &bytes.Buffer{}
	sendSnapshot := func() error {
		buf.Reset()
		snapshot := statistic.DefaultManager.Snapshot()
		if err := json.NewEncoder(buf).Encode(snapshot); err != nil {
			return err
		}

		if conn == nil {
			_, err := w.Write(buf.Bytes())
			w.(http.Flusher).Flush()
			return err
		}
		return wsWriteServerText(conn, buf.Bytes())
	}

	if err := sendSnapshot(); err != nil || r.Context().Err() != nil {
		return
	}

	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-tick.C:
			if err := sendSnapshot(); err != nil {
				return
			}
		}
	}
}

// closeTimeout is how long a request waits for the connections to be closed. Closing one
// whose path died may take half a minute, as it has to write first.
const closeTimeout = time.Second

func closeTrackers(trackers ...statistic.Tracker) {
	var wg sync.WaitGroup
	for _, c := range trackers {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = c.Abort()
		}()
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(closeTimeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
}

func closeConnection(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if c := statistic.DefaultManager.Get(id); c != nil {
		closeTrackers(c)
	}
	render.NoContent(w, r)
}

func closeAllConnections(w http.ResponseWriter, r *http.Request) {
	var trackers []statistic.Tracker
	statistic.DefaultManager.Range(func(c statistic.Tracker) bool {
		trackers = append(trackers, c)
		return true
	})
	closeTrackers(trackers...)
	render.NoContent(w, r)
}

func setSmartBlock(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if c := statistic.DefaultManager.Get(id); c != nil {
		c.Info().Metadata.SetSmartBlock("blocked")
		closeTrackers(c)
	}
	render.NoContent(w, r)
}
