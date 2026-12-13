package main

import (
	reworkinternal "ssqs/rework-internal"
)

func main() {
	transport := reworkinternal.LoadConfig("./simple.yaml")
	transport.Start()

}
