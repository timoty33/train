package stream

import (
	"bufio"
	"context"
	"errors"
	"time"

	wt "github.com/quic-go/webtransport-go"
)

var ErrNilSession = errors.New("stream: nil webtransport session")

// OpenSendUni abre uma stream unidirecional de envio na sessão, injeta o Header inicial em CBOR
// e inicializa o buffer de escrita para os próximos pacotes.
func OpenSendUni(ctx context.Context, sess *wt.Session, h Header) (*SendUniStream, error) {
	if sess == nil {
		return nil, ErrNilSession
	}

	raw, err := sess.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, err
	}

	if err := WriteHeader(raw, h); err != nil {
		raw.CancelWrite(1)
		return nil, err
	}

	return WrapSendUni(raw, h), nil
}

// OpenSendBidi abre uma stream bidirecional de envio na sessão, injeta o Header inicial em CBOR
// e inicializa os buffers de leitura e escrita.
func OpenSendBidi(ctx context.Context, sess *wt.Session, h Header) (*SendBidiStream, error) {
	if sess == nil {
		return nil, ErrNilSession
	}

	raw, err := sess.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}

	if err := WriteHeader(raw, h); err != nil {
		raw.CancelWrite(1)
		raw.CancelRead(1)
		return nil, err
	}

	return WrapSendBidi(raw, h), nil
}

// AcceptReceiveUni aguarda uma stream unidirecional aberta pelo outro lado,
// lê o Header CBOR inicial e prepara o buffer para ler os envios contínuos daquela stream.
func AcceptReceiveUni(ctx context.Context, sess *wt.Session) (*ReceiveUniStream, error) {
	if sess == nil {
		return nil, ErrNilSession
	}

	raw, err := sess.AcceptUniStream(ctx)
	if err != nil {
		return nil, err
	}

	in := newInboundReader(raw, DefaultMaxPayloadBytes)
	h, err := ReadHeader(in.bufReader)
	if err != nil {
		raw.CancelRead(1)
		return nil, err
	}

	return &ReceiveUniStream{
		ID:        int64(raw.StreamID()),
		Header:    h,
		CreatedAt: time.Now(),
		in:        in,
		raw:       raw,
	}, nil
}

// AcceptReceiveBidi aguarda uma stream bidirecional aberta pelo outro lado,
// lê o Header CBOR inicial e prepara os buffers de leitura e escrita.
func AcceptReceiveBidi(ctx context.Context, sess *wt.Session) (*ReceiveBidiStream, error) {
	if sess == nil {
		return nil, ErrNilSession
	}

	raw, err := sess.AcceptStream(ctx)
	if err != nil {
		return nil, err
	}

	in := newInboundReader(raw, DefaultMaxPayloadBytes)
	h, err := ReadHeader(in.bufReader)
	if err != nil {
		raw.CancelRead(1)
		raw.CancelWrite(1)
		return nil, err
	}

	return &ReceiveBidiStream{
		ID:         int64(raw.StreamID()),
		Header:     h,
		CreatedAt:  time.Now(),
		maxPayload: DefaultMaxPayloadBytes,
		in:         in,
		writer:     bufio.NewWriterSize(raw, DefaultBufferSize),
		raw:        raw,
	}, nil
}

// WrapSendUni encapsula um *wt.SendStream já aberto com Header associado.
func WrapSendUni(raw *wt.SendStream, h Header) *SendUniStream {
	var id int64
	if raw != nil {
		id = int64(raw.StreamID())
	}
	return &SendUniStream{
		ID:         id,
		Header:     h,
		CreatedAt:  time.Now(),
		maxPayload: DefaultMaxPayloadBytes,
		writer:     bufio.NewWriterSize(raw, DefaultBufferSize),
		raw:        raw,
	}
}

// WrapReceiveUni encapsula um *wt.ReceiveStream vinculando-o diretamente a um Header
// (útil quando a stream já pertence a um tipo específico configurado no train).
func WrapReceiveUni(raw *wt.ReceiveStream, h Header) *ReceiveUniStream {
	var id int64
	if raw != nil {
		id = int64(raw.StreamID())
	}
	return &ReceiveUniStream{
		ID:        id,
		Header:    h,
		CreatedAt: time.Now(),
		in:        newInboundReader(raw, DefaultMaxPayloadBytes),
		raw:       raw,
	}
}

// WrapSendBidi encapsula um *wt.Stream bidirecional de envio já aberto com Header associado.
func WrapSendBidi(raw *wt.Stream, h Header) *SendBidiStream {
	var id int64
	if raw != nil {
		id = int64(raw.StreamID())
	}
	return &SendBidiStream{
		ID:         id,
		Header:     h,
		CreatedAt:  time.Now(),
		maxPayload: DefaultMaxPayloadBytes,
		writer:     bufio.NewWriterSize(raw, DefaultBufferSize),
		in:         newInboundReader(raw, DefaultMaxPayloadBytes),
		raw:        raw,
	}
}

// WrapReceiveBidi encapsula um *wt.Stream bidirecional de recebimento vinculando-o a um Header.
func WrapReceiveBidi(raw *wt.Stream, h Header) *ReceiveBidiStream {
	var id int64
	if raw != nil {
		id = int64(raw.StreamID())
	}
	return &ReceiveBidiStream{
		ID:         id,
		Header:     h,
		CreatedAt:  time.Now(),
		maxPayload: DefaultMaxPayloadBytes,
		in:         newInboundReader(raw, DefaultMaxPayloadBytes),
		writer:     bufio.NewWriterSize(raw, DefaultBufferSize),
		raw:        raw,
	}
}
