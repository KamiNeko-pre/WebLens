package main

import (
	"os"

	"gorelay/internal/runtimehost"
)

func main() {
	runtimehost.Main("worker", os.Args[1:])
}
