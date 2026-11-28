package relay

import "os"

func debugGetenv(k string) string { return os.Getenv(k) }
