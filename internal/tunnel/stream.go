package tunnel

import (
	"context"
	"errors"
	"io"
)

// pumpReaderToFrame reads from r in bounded chunks and streams them as ordered TunnelFrames.
// On io.EOF it sends endType without an error; on read or send failures it notifies the peer.
func pumpReaderToFrame(
	ctx context.Context,
	reqID string,
	chunkType string,
	endType string,
	r io.Reader,
	chunkSize int,
	send func(TunnelFrame) error,
) error {
	// Fall back to the protocol default when no explicit chunk size is provided.
	if chunkSize <= 0 {
		chunkSize = defaultChunkSize
	}

	buf := make([]byte, chunkSize)
	var seq int64

	for {
		// Stop pumping early if the request context is canceled or times out.
		if err := ctx.Err(); err != nil {
			_ = send(TunnelFrame{Type: frameCancel, ReqID: reqID, Error: err.Error()})
			return err
		}

		n, readErr := r.Read(buf)
		if n > 0 {
			seq++
			// Copy into a fresh slice so reusing buf on the next iteration cannot corrupt queued frames.
			payload := make([]byte, n)
			copy(payload, buf[:n])
			if err := send(TunnelFrame{
				Type:  chunkType,
				ReqID: reqID,
				Seq:   seq,
				Data:  payload,
			}); err != nil {
				return err
			}
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return send(TunnelFrame{Type: endType, ReqID: reqID})
			}

			// Report stream read failures before returning so the receiver can abort cleanly.
			_ = send(TunnelFrame{Type: endType, ReqID: reqID, Error: readErr.Error()})
			return readErr
		}
	}
}
