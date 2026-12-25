package util

import (
	"bytes"
	"io"
	"regexp"
	"strconv"
)

// kubectl prints one line per listening address, so match only the IPv4 one to see each forward once.
var forwardingRegex = regexp.MustCompile(`^Forwarding from 127\.0\.0\.1:(\d+) -> \d+`)

// LocalPortWriter receives the output of `kubectl port-forward`, copies it to Out,
// and calls OnForward with the local port of each forward, in the order the ports were requested.
type LocalPortWriter struct {
	Out       io.Writer
	OnForward func(localPort int)
	pending   []byte
}

func (w *LocalPortWriter) Write(p []byte) (int, error) {
	w.pending = append(w.pending, p...)
	for {
		line, rest, found := bytes.Cut(w.pending, []byte("\n"))
		if !found {
			break
		}
		w.pending = rest
		if match := forwardingRegex.FindSubmatch(line); match != nil {
			port, err := strconv.Atoi(string(match[1]))
			if err != nil {
				return 0, err
			}
			w.OnForward(port)
		}
	}
	return w.Out.Write(p)
}
