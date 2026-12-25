// Go owns the browser-facing API. Rust owns strategy state and Arrow production.
package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"backtestgateway/control"
	"google.golang.org/protobuf/proto"
)

const maxFrame = 1 << 20

type engineClient struct {
	socket string
	mu     sync.Mutex
	conn   net.Conn
	mode   string
	mux    *multiplexConnection
}

func (client *engineClient) call(request *control.Request) (*control.Reply, error) {
	if client.mode == "multiplex" {
		return client.callMux(request)
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	return client.callLocked(request)
}

func (client *engineClient) callLocked(request *control.Request) (*control.Reply, error) {
	if client.conn == nil {
		conn, err := net.DialTimeout("unix", client.socket, 3*time.Second)
		if err != nil {
			return nil, err
		}
		client.conn = conn
	}
	reply, err := client.exchange(request)
	if err != nil {
		client.conn.Close()
		client.conn = nil
		return nil, err
	}
	if reply.Version != 1 {
		return nil, errors.New("incompatible Rust protocol")
	}
	if reply.Error != "" {
		return nil, errors.New(reply.Error)
	}
	return reply, nil
}

func (client *engineClient) exchange(request *control.Request) (*control.Reply, error) {
	if err := client.conn.SetDeadline(time.Now().Add(2 * time.Minute)); err != nil {
		return nil, err
	}
	if err := writeRequest(client.conn, request); err != nil {
		return nil, err
	}
	return readReply(client.conn)
}

func writeRequest(conn net.Conn, request *control.Request) error {
	request.Version = 1
	payload, err := proto.Marshal(request)
	if err != nil {
		return err
	}
	if len(payload) == 0 || len(payload) > maxFrame {
		return errors.New("invalid command size")
	}
	frame := make([]byte, 4+len(payload))
	binary.LittleEndian.PutUint32(frame, uint32(len(payload)))
	copy(frame[4:], payload)
	n, err := conn.Write(frame)
	if err != nil {
		return err
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	return nil
}

func readReply(conn net.Conn) (*control.Reply, error) {
	var err error
	var header [4]byte
	if _, err = io.ReadFull(conn, header[:]); err != nil {
		return nil, err
	}
	length := binary.LittleEndian.Uint32(header[:])
	if length == 0 || length > maxFrame {
		return nil, errors.New("invalid engine reply size")
	}
	body := make([]byte, length)
	if _, err = io.ReadFull(conn, body); err != nil {
		return nil, err
	}
	reply := new(control.Reply)
	if err = proto.Unmarshal(body, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

type gateway struct {
	engine      engineClient
	transferDir string
	location    string
}

func jsonError(w http.ResponseWriter, status int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}

func jsonReply(w http.ResponseWriter, reply *control.Reply) {
	w.Header().Set("Content-Type", "application/json")
	w.Write(reply.MetadataJson)
}

func (g *gateway) symbols(w http.ResponseWriter, _ *http.Request) {
	started := time.Now()
	reply, err := g.engine.call(&control.Request{Operation: control.Operation_LIST_SYMBOLS})
	if err != nil {
		jsonError(w, http.StatusBadGateway, err)
		return
	}
	w.Header().Set("Server-Timing", fmt.Sprintf("ipc;dur=%.3f", float64(time.Since(started))/float64(time.Millisecond)))
	w.Header().Set("X-Backtest-Location", g.location)
	jsonReply(w, reply)
}

func getUint(r *http.Request, name string, fallback uint64, bits int) (uint64, error) {
	value := r.URL.Query().Get(name)
	if value == "" {
		return fallback, nil
	}
	number, err := strconv.ParseUint(value, 10, bits)
	if err != nil {
		return 0, fmt.Errorf("invalid %s", name)
	}
	return number, nil
}

func (g *gateway) backtest(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("X-Backtest-Request") != "run" {
		jsonError(w, http.StatusForbidden, errors.New("backtest request header required"))
		return
	}
	fast, err := getUint(r, "fast", 20, 32)
	if err != nil {
		jsonError(w, http.StatusBadRequest, err)
		return
	}
	slow, err := getUint(r, "slow", 50, 32)
	if err != nil {
		jsonError(w, http.StatusBadRequest, err)
		return
	}
	lots, err := getUint(r, "lots", 50, 64)
	if err != nil {
		jsonError(w, http.StatusBadRequest, err)
		return
	}
	summaryOnly := false
	if raw := r.URL.Query().Get("summary_only"); raw != "" {
		summaryOnly, err = strconv.ParseBool(raw)
		if err != nil {
			jsonError(w, http.StatusBadRequest, errors.New("summary_only must be true or false"))
			return
		}
	}
	symbol := r.URL.Query().Get("symbol")
	if symbol == "" {
		symbol = "BTCUSDT"
	}
	reply, err := g.engine.call(&control.Request{
		Operation: control.Operation_RUN_BACKTEST, Universe: symbol,
		Fast: uint32(fast), Slow: uint32(slow), QuantityLots: lots,
		SummaryOnly: summaryOnly, StartDate: r.URL.Query().Get("start_date"), EndDate: r.URL.Query().Get("end_date"),
	})
	if err != nil {
		jsonError(w, http.StatusBadRequest, err)
		return
	}
	jsonReply(w, reply)
}

func (g *gateway) chart(w http.ResponseWriter, r *http.Request) {
	days, err := getUint(r, "days", 7, 32)
	if err != nil {
		jsonError(w, http.StatusBadRequest, err)
		return
	}
	offset, err := getUint(r, "offset", 0, 64)
	if err != nil {
		jsonError(w, http.StatusBadRequest, err)
		return
	}
	rows, err := getUint(r, "rows", 0, 32)
	if err != nil {
		jsonError(w, http.StatusBadRequest, err)
		return
	}
	data, release, ipcTime, mapTime, err := g.chartTransfer(&control.Request{Operation: control.Operation_GET_CHART_DATA,
		RunId: r.URL.Query().Get("run_id"), Symbol: r.URL.Query().Get("symbol"),
		Days: uint32(days), Offset: offset, Rows: uint32(rows)})
	if err != nil {
		jsonError(w, http.StatusBadRequest, err)
		return
	}
	defer release()
	w.Header().Set("Content-Type", "application/vnd.apache.arrow.file")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Header().Set("Server-Timing", fmt.Sprintf("ipc;dur=%.3f, mmap;dur=%.3f",
		float64(ipcTime)/float64(time.Millisecond), float64(mapTime)/float64(time.Millisecond)))
	if _, err := w.Write(data); err != nil {
		log.Printf("chart stream ended: %v", err)
	}
}

func (g *gateway) chartTransfer(request *control.Request) ([]byte, func(), time.Duration, time.Duration, error) {
	// A Windows shared section is retained by the engine on this connection.
	// Open it and acknowledge ownership. Serial mode holds the lock across the handoff.
	call := g.engine.call
	if g.engine.mode == "serial" {
		g.engine.mu.Lock()
		defer g.engine.mu.Unlock()
		call = g.engine.callLocked
	}
	started := time.Now()
	reply, err := call(request)
	ipcTime := time.Since(started)
	if err != nil {
		return nil, nil, ipcTime, 0, err
	}
	started = time.Now()
	data, release, err := g.mapArrow(reply)
	mapTime := time.Since(started)
	if reply.ArrowMapping != "" {
		_, ackErr := call(&control.Request{
			Operation: control.Operation_RELEASE_ARROW, ArrowMapping: reply.ArrowMapping,
		})
		if ackErr != nil {
			if g.engine.mode == "serial" && g.engine.conn != nil {
				g.engine.conn.Close()
				g.engine.conn = nil
			}
			if release != nil {
				release()
			}
			return nil, nil, ipcTime, mapTime, ackErr
		}
	}
	return data, release, ipcTime, mapTime, err
}

func (g *gateway) mapArrow(reply *control.Reply) ([]byte, func(), error) {
	if reply.ArrowMapping != "" {
		if reply.ArrowPath != "" || !strings.HasPrefix(reply.ArrowMapping, "Local\\BacktestEngine-") ||
			reply.ArrowBytes == 0 || reply.ArrowBytes > 128<<20 {
			return nil, nil, errors.New("engine returned an invalid Arrow mapping")
		}
		return mapNamed(reply.ArrowMapping, int(reply.ArrowBytes))
	}
	path := filepath.Clean(reply.ArrowPath)
	// Windows canonical paths may have extended-length prefixes. Compare the
	// directory identity rather than its textual spelling.
	parentPath := filepath.Dir(path)
	sameDirectory := parentPath == g.transferDir
	if !sameDirectory && runtime.GOOS == "windows" {
		// Rust's canonical Windows paths have a verbatim prefix; Go's
		// resolved directory may use normal drive-letter/UNC spelling.
		parentPath = strings.TrimPrefix(parentPath, "\\\\?\\")
		if strings.HasPrefix(parentPath, "UNC\\") {
			parentPath = "\\\\" + strings.TrimPrefix(parentPath, "UNC\\")
		}
		sameDirectory = strings.EqualFold(parentPath, g.transferDir)
	}
	if !sameDirectory {
		parent, parentErr := os.Stat(filepath.Dir(path))
		root, rootErr := os.Stat(g.transferDir)
		sameDirectory = parentErr == nil && rootErr == nil && os.SameFile(parent, root)
	}
	if !sameDirectory || filepath.Ext(path) != ".arrow" {
		return nil, nil, errors.New("engine returned an invalid transfer path")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || uint64(info.Size()) != reply.ArrowBytes || info.Size() > 128<<20 {
		return nil, nil, errors.New("engine returned an invalid Arrow file")
	}
	data, unmap, err := mapFile(file, int(info.Size()))
	if err != nil {
		file.Close()
		os.Remove(path)
		return nil, nil, err
	}
	return data, func() {
		unmap()
		os.Remove(path)
	}, nil
}

func (g *gateway) clearIndex(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("X-Chart-Cache") != "clear" {
		jsonError(w, http.StatusForbidden, errors.New("cache clear header required"))
		return
	}
	reply, err := g.engine.call(&control.Request{Operation: control.Operation_CLEAR_REPLAY_INDEX})
	if err != nil {
		jsonError(w, http.StatusBadGateway, err)
		return
	}
	jsonReply(w, reply)
}

func main() {
	listen := flag.String("listen", "127.0.0.1:18765", "loopback HTTP address")
	socket := flag.String("socket", "", "Rust Unix socket")
	transfer := flag.String("transfer-dir", "", "Arrow transfer directory")
	web := flag.String("web", "", "chart web assets")
	mode := flag.String("ipc-mode", "multiplex", "IPC mode: serial or multiplex")
	location := flag.String("location", "VM", "backend location displayed by the dashboard")
	flag.Parse()
	if *mode != "serial" && *mode != "multiplex" {
		log.Fatal("Invalid IPC mode")
	}
	host, _, err := net.SplitHostPort(*listen)
	if err != nil || !net.ParseIP(host).IsLoopback() || *socket == "" || *transfer == "" || *web == "" {
		log.Fatal("loopback listen, socket, transfer-dir and web arguments are required")
	}
	transferDir, err := filepath.EvalSymlinks(*transfer)
	if err != nil {
		log.Fatal(err)
	}
	transferDir, err = filepath.Abs(transferDir)
	if err != nil {
		log.Fatal(err)
	}
	g := &gateway{engine: engineClient{socket: *socket, mode: *mode}, transferDir: transferDir, location: *location}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/symbols", g.symbols)
	mux.HandleFunc("POST /api/backtest", g.backtest)
	mux.HandleFunc("GET /api/chart", g.chart)
	mux.HandleFunc("POST /api/schedule/clear", g.clearIndex)
	for _, name := range []string{"app.js", "style.css", "arrow.js", "arrow-LICENSE.txt", "arrow-NOTICE.txt"} {
		mux.HandleFunc("GET /"+name, func(w http.ResponseWriter, r *http.Request) {
			http.ServeFile(w, r, filepath.Join(*web, name))
		})
	}
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, filepath.Join(*web, "index.html"))
	})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Backtest-IPC-Mode", *mode)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		mux.ServeHTTP(w, r)
	})
	server := &http.Server{Addr: *listen, Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout: 60 * time.Second, WriteTimeout: 2 * time.Minute}
	log.Printf("Go chart gateway listening on http://%s", *listen)
	log.Fatal(server.ListenAndServe())
}
