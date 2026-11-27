package stream

import (
	"errors"
	"fmt"
	"io"
)

// MaxHeaderBytes limita o tamanho máximo do Header CBOR na abertura da stream (64 KB).
const MaxHeaderBytes int64 = 64 * 1024

var (
	ErrEmptyStreamType = errors.New("stream: header type is required")
	ErrHeaderTooLarge  = errors.New("stream: header exceeds maximum allowed size")
)

// WriteHeader serializa o Header em CBOR com prefixo de 4 bytes de tamanho e grava na stream.
func WriteHeader(w io.Writer, h Header) error {
	if h.Type == "" {
		return ErrEmptyStreamType
	}

	frame, err := EncodeCBORFrame(h, MaxHeaderBytes)
	if err != nil {
		if errors.Is(err, ErrPayloadTooLarge) {
			return ErrHeaderTooLarge
		}
		return fmt.Errorf("stream: encode cbor header: %w", err)
	}

	if _, err := w.Write(frame); err != nil {
		return fmt.Errorf("stream: write header: %w", err)
	}
	return nil
}

// ReadHeader lê os primeiros bytes da stream ([4 bytes tamanho] + [CBOR Header]) com io.ReadFull,
// deixando o leitor posicionado exatamente no primeiro byte dos dados da aplicação.
func ReadHeader(r io.Reader) (Header, error) {
	var h Header
	if err := DecodeCBORFrame(r, &h, MaxHeaderBytes); err != nil {
		if errors.Is(err, ErrPayloadTooLarge) {
			return Header{}, ErrHeaderTooLarge
		}
		return Header{}, fmt.Errorf("stream: decode cbor header: %w", err)
	}
	if h.Type == "" {
		return Header{}, ErrEmptyStreamType
	}
	return h, nil
}
