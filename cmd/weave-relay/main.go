// Command weave-relay runs the reference relay rendezvous server.
package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"

	"github.com/parithosh-varma/weave/internal/relay"
)

func main() {
	port := flag.Int("port", 8795, "listen port")
	flag.Parse()
	srv := relay.NewServer()
	srv.Logf = func(f string, a ...any) { fmt.Printf("[relay] "+f+"\n", a...) }
	fmt.Printf("weave relay on :%d\n", *port)
	if err := http.ListenAndServe(fmt.Sprintf(":%d", *port), srv.Handler()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
