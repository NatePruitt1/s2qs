package main

import (
	"context"
	"ssqs/internal"
)

func main() {
	transport := internal.TransportFromConfigFile("./simple.yaml")
	transport.Start(context.Background())

}
