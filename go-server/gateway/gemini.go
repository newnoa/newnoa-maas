package main

import (
	"bytes"
	"net/http"
)

type geminiWriter struct{ http.ResponseWriter }

func (w *geminiWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func completeGeminiEvents(raw []byte) (complete, tail []byte) {
	end := 0
	if index := bytes.LastIndex(raw, []byte("\n\n")); index >= 0 {
		end = index + 2
	}
	if index := bytes.LastIndex(raw, []byte("\n\r\n")); index >= 0 {
		end = max(end, index+3)
	}
	if end == 0 {
		return nil, raw
	}
	return raw[:end], raw[end:]
}

func (e *evidence) observeGemini(data []byte) bool {
	if err := e.gemini.Observe(data); err != nil {
		return false
	}
	e.input, e.output, e.cached = e.gemini.Input, e.gemini.Output, e.gemini.Cached
	e.done = e.gemini.Terminal
	return true
}
