package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"procanchorage/runtime"
)

var ticketPattern = regexp.MustCompile("^[a-zA-Z0-9_-]{1,32}$")

type controls struct {
	healthFile    string
	exitFile      string
	cleanExitFile string
	workDir       string
	stopDelay     time.Duration
	ignoreTERM    bool
}

func main() {
	var options controls
	flag.StringVar(&options.healthFile, "health-file", "", "read optional probe response mode from this file")
	flag.StringVar(&options.exitFile, "exit-file", "", "consume this file and exit with status 42")
	flag.StringVar(&options.cleanExitFile, "clean-exit-file", "", "consume this file and exit cleanly with status 0")
	flag.StringVar(&options.workDir, "work-dir", "", "use a private directory for in-flight request control")
	flag.DurationVar(&options.stopDelay, "stop-delay", 0, "delay teardown after closing the listener")
	flag.BoolVar(&options.ignoreTERM, "ignore-term", false, "suppress graceful termination for proof of escalation")
	flag.Parse()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(signals)
	inherited, err := runtime.AcceptInherited()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	fmt.Printf("service=%s generation=%d pid=%d ready-to-serve\n", inherited.Service, inherited.Generation, os.Getpid())
	mux := http.NewServeMux()
	setIdentity := func(writer http.ResponseWriter) {
		writer.Header().Set(runtime.GenerationHeader, strconv.FormatUint(inherited.Generation, 10))
		writer.Header().Set(runtime.PIDHeader, strconv.Itoa(os.Getpid()))
	}
	mux.HandleFunc("GET /ready", func(writer http.ResponseWriter, request *http.Request) {
		setIdentity(writer)
		if options.healthFile != "" {
			status, _ := os.ReadFile(options.healthFile)
			switch strings.TrimSpace(string(status)) {
			case "refuse":
				http.Error(writer, "fixture readiness refused", http.StatusServiceUnavailable)
				return
			case "timeout":
				select {
				case <-request.Context().Done():
					return
				case <-time.After(2 * time.Second):
				}
			case "mismatch":
				writer.Header().Set(runtime.GenerationHeader, "0")
			}
		}
		writer.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /value", func(writer http.ResponseWriter, _ *http.Request) {
		setIdentity(writer)
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"service": inherited.Service, "generation": inherited.Generation, "pid": os.Getpid(),
		})
	})
	mux.HandleFunc("GET /work", options.work)
	server := &http.Server{
		Handler: mux, ReadHeaderTimeout: time.Second, WriteTimeout: 10 * time.Second,
	}
	finished := make(chan error, 1)
	go func() { finished <- server.Serve(inherited.Listener) }()
	if options.exitFile != "" {
		go waitForExit(options.exitFile)
	}
	if options.cleanExitFile != "" {
		go waitForCleanExit(options.cleanExitFile)
	}
	for {
		select {
		case err := <-finished:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(3)
			}
			return
		case <-signals:
			if options.ignoreTERM {
				fmt.Println("fixture intentionally ignored the termination request")
				continue
			}
			fmt.Println("fixture draining")
			ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
			err := server.Shutdown(ctx)
			cancel()
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(4)
			}
			time.Sleep(options.stopDelay)
			fmt.Println("fixture stopped")
			return
		}
	}
}

func waitForExit(path string) {
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		if err := os.Remove(path); err == nil {
			fmt.Println("fixture controlled exit 42")
			os.Exit(42)
		}
	}
}

func waitForCleanExit(path string) {
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		if err := os.Remove(path); err == nil {
			fmt.Println("fixture controlled clean exit 0")
			os.Exit(0)
		}
	}
}

func (options controls) work(writer http.ResponseWriter, request *http.Request) {
	ticket := request.URL.Query().Get("ticket")
	if options.workDir == "" || !ticketPattern.MatchString(ticket) {
		http.Error(writer, "invalid fixture work ticket", http.StatusBadRequest)
		return
	}
	stem := filepath.Join(options.workDir, ticket)
	if err := os.WriteFile(stem+".started", []byte("in flight\n"), 0600); err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)
		return
	}
	tick := time.NewTicker(15 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := os.Stat(stem + ".release"); err == nil {
			_, _ = fmt.Fprintln(writer, "completed "+ticket)
			return
		}
		select {
		case <-request.Context().Done():
			return
		case <-tick.C:
		}
	}
}
