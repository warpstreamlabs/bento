package io

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Jeffail/shutdown"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/message"
)

type httpServerFailingWriter struct {
	http.ResponseWriter
	err error
}

func (w httpServerFailingWriter) Write([]byte) (int, error) {
	return 0, w.err
}

type httpServerGetCounter struct {
	value int64
}

func (c *httpServerGetCounter) Incr(n int64) {
	c.value += n
}

func (c *httpServerGetCounter) IncrFloat64(n float64) {
	c.value += int64(n)
}

func TestHTTPServerGetAcknowledgesWriteResult(t *testing.T) {
	writeErr := errors.New("write failed")
	single := message.QuickBatch([][]byte{[]byte("first")})
	multipartBatch := message.QuickBatch([][]byte{[]byte("first"), []byte("second")})

	for _, tc := range []struct {
		name    string
		payload message.Batch
		wantErr error
	}{
		{"single/success", single, nil},
		{"single/failure", single, writeErr},
		{"multipart/success", multipartBatch, nil},
		{"multipart/failure", multipartBatch, writeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transactions := make(chan message.Transaction, 1)
			acks := make(chan error, 1)
			transactions <- message.NewTransaction(tc.payload, acks)

			sent, batchesSent := &httpServerGetCounter{}, &httpServerGetCounter{}
			h := httpServerOutput{
				conf: hsoConfig{
					AllowedVerbs: map[string]struct{}{http.MethodGet: {}},
					Timeout:      time.Second,
				},
				transactions:  transactions,
				mGetSent:      sent,
				mGetBatchSent: batchesSent,
				shutSig:       shutdown.NewSignaller(),
			}

			recorder := httptest.NewRecorder()
			var w http.ResponseWriter = recorder
			if tc.wantErr != nil {
				w = httpServerFailingWriter{ResponseWriter: recorder, err: writeErr}
			}
			h.getHandler(w, httptest.NewRequest(http.MethodGet, "/", nil))

			require.Len(t, acks, 1)
			ack := <-acks
			if tc.wantErr != nil {
				require.ErrorIs(t, ack, tc.wantErr)
				require.Zero(t, sent.value)
				require.Zero(t, batchesSent.value)
			} else {
				require.NoError(t, ack)
				require.Equal(t, http.StatusOK, recorder.Code)
				require.NotEmpty(t, recorder.Body.Bytes())
				require.EqualValues(t, tc.payload.Len(), sent.value)
				require.EqualValues(t, 1, batchesSent.value)
			}
		})
	}
}
