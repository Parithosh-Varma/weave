// Command weave-relay runs the reference relay rendezvous server.
package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/parithosh-varma/weave/internal/relay"
)

func main() {
	port := flag.Int("port", 8795, "listen port")
	flag.Parse()
	srv := relay.NewServer()
	srv.Logf = func(f string, a ...any) {
		fmt.Printf("%s [relay] "+f+"\n", append([]any{time.Now().Format("15:04:05")}, a...)...)
	}
	fmt.Printf("weave relay on :%d\n", *port)
	if err := http.ListenAndServe(fmt.Sprintf(":%d", *port), srv.Handler()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
