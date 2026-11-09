// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof on http.DefaultServeMux
	"os"
	"runtime"
)

// pprofAddr, when set, serves net/http/pprof so a run can be profiled from
// the client side (goroutine, mutex, block, CPU and execution trace).
var pprofAddr string

func init() {
	flag.StringVar(&pprofAddr, "pprof-addr", "", "serve net/http/pprof on this address (for example 127.0.0.1:6061); empty disables it")
}

// startPprof listens on pprofAddr and serves pprof for the life of the
// process; the listener closes when the process exits. Mutex and block
// sampling are enabled only when pprof is requested.
func startPprof() error {
	if pprofAddr == "" {
		return nil
	}
	ln, err := net.Listen("tcp", pprofAddr)
	if err != nil {
		return fmt.Errorf("failed to listen on --pprof-addr %s: %w", pprofAddr, err)
	}
	runtime.SetMutexProfileFraction(10)
	runtime.SetBlockProfileRate(int(1e6)) // sample blocking events of about 1ms
	go func() {
		if err := http.Serve(ln, nil); err != nil && !errors.Is(err, net.ErrClosed) {
			fmt.Fprintf(os.Stderr, "pprof server stopped: %v\n", err)
		}
	}()
	fmt.Printf("pprof listening on %s\n", ln.Addr())
	return nil
}
