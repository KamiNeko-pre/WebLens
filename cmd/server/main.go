package main

import (
	"os"

	"gorelay/internal/runtimehost"
)

func main() {
	runtimehost.Main("app", os.Args[1:])
}
