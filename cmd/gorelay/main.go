package main

import (
	"os"

	"gorelay/internal/runtimehost"
)

func main() {
	runtimehost.Main("all", os.Args[1:])
}
