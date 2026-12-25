package util

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocalPortWriter(t *testing.T) {
	const output = "Forwarding from 127.0.0.1:50001 -> 8265\n" +
		"Forwarding from [::1]:50001 -> 8265\n" +
		"Forwarding from 127.0.0.1:50002 -> 8000\n" +
		"Handling connection for 50001\n"

	var out bytes.Buffer
	var ports []int
	w := &LocalPortWriter{Out: &out, OnForward: func(port int) { ports = append(ports, port) }}

	// Output from a child process can be split at any byte.
	for _, b := range []byte(output) {
		_, err := w.Write([]byte{b})
		require.NoError(t, err)
	}

	assert.Equal(t, []int{50001, 50002}, ports)
	assert.Equal(t, output, out.String())
}
