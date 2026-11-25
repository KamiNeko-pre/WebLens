package main

import (
	"os"

	"gorelay/internal/luaprocess"
)

func main() {
	luaprocess.Main(os.Args[1:])
}
