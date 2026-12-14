package main

import "ssqs/internal"

func main() {
	transport := internal.LoadConfig("./simple.yaml")
	transport.Start()

}
