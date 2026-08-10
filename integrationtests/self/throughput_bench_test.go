package self_test

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/dropsign/quic-go"
	"github.com/stretchr/testify/require"
)

const (
	streamBenchmarkTransferSize = 64 << 20
	streamBenchmarkChunkSize    = 64 << 10
)

type streamBenchmarkResult struct {
	n   int64
	err error
}

func BenchmarkStreamIngress64MiB(b *testing.B) {
	benchmarkStreamIngress(b, nil)
}

func BenchmarkStreamIngressWindow1MiB64MiB(b *testing.B) {
	benchmarkStreamIngress(b, &quic.Config{
		InitialStreamReceiveWindow:     1 << 20,
		MaxStreamReceiveWindow:         4 << 20,
		InitialConnectionReceiveWindow: 4 << 20,
		MaxConnectionReceiveWindow:     32 << 20,
	})
}

func benchmarkStreamIngress(b *testing.B, conf *quic.Config) {
	b.Helper()
	b.ReportAllocs()
	b.SetBytes(streamBenchmarkTransferSize)

	ln, err := quic.Listen(newUDPConnLocalhost(b), getTLSConfig(), getQuicConfig(conf))
	require.NoError(b, err)
	defer ln.Close()

	clientConn, err := quic.Dial(context.Background(), newUDPConnLocalhost(b), ln.Addr(), getTLSClientConfig(), getQuicConfig(conf))
	require.NoError(b, err)
	defer clientConn.CloseWithError(0, "benchmark done")

	serverConn, err := ln.Accept(context.Background())
	require.NoError(b, err)
	defer serverConn.CloseWithError(0, "benchmark done")

	results := make(chan streamBenchmarkResult, 16)
	go func() {
		for {
			str, err := serverConn.AcceptStream(context.Background())
			if err != nil {
				return
			}
			go func(str *quic.Stream) {
				n, copyErr := io.CopyBuffer(io.Discard, str, make([]byte, streamBenchmarkChunkSize))
				closeErr := str.Close()
				results <- streamBenchmarkResult{n: n, err: firstStreamBenchmarkError(copyErr, closeErr)}
			}(str)
		}
	}()

	payload := make([]byte, streamBenchmarkChunkSize)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		str, err := clientConn.OpenStreamSync(context.Background())
		require.NoError(b, err)
		require.NoError(b, str.SetDeadline(time.Now().Add(30*time.Second)))

		written := 0
		for written < streamBenchmarkTransferSize {
			chunk := payload
			if remain := streamBenchmarkTransferSize - written; remain < len(chunk) {
				chunk = chunk[:remain]
			}
			n, err := str.Write(chunk)
			written += n
			require.NoError(b, err)
		}
		require.NoError(b, str.Close())

		res := <-results
		require.NoError(b, res.err)
		require.EqualValues(b, streamBenchmarkTransferSize, res.n)
	}
	b.StopTimer()
}

func firstStreamBenchmarkError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
