package engine

import (
	"net/url"

	lua "github.com/yuin/gopher-lua"
	"gorelay/internal/acquisition"
)

func URLQueryValue(L *lua.LState) int {
	value, err := acquisition.URLQueryValue(L.CheckString(1), L.CheckString(2))
	if err != nil {
		return pushLuaError(L, err)
	}
	L.Push(lua.LString(value))
	return 1
}

// URLEncode percent-encodes a string for safe use as a query parameter value.
// Connectors that build request URLs by concatenation must encode multi-word
// queries; a literal space in the URL breaks the request before it is sent.
func URLEncode(L *lua.LState) int {
	L.Push(lua.LString(url.QueryEscape(L.CheckString(1))))
	return 1
}
