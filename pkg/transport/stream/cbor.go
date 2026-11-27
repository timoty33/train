package stream

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"time"

	"github.com/fxamacker/cbor/v2"
)

const (
	// DefaultBufferSize é o tamanho do buffer interno de leitura/escrita por stream (16 KB).
	DefaultBufferSize = 16 * 1024

	// DefaultMaxPayloadBytes limita o tamanho máximo padrão de uma única mensagem (1 MB).
	DefaultMaxPayloadBytes int64 = 1 * 1024 * 1024
)

var (
	ErrPayloadTooLarge = errors.New("stream: payload exceeds maximum allowed size")
	ErrEmptyPayload    = errors.New("stream: empty payload")
)

var (
	cborEnc cbor.EncMode
	cborDec cbor.DecMode
)

func init() {
	var err error
	cborEnc, err = cbor.EncOptions{
		Time: cbor.TimeUnixDynamic,
	}.EncMode()
	if err != nil {
		panic(fmt.Sprintf("stream: init cbor encoder: %v", err))
	}

	cborDec, err = cbor.DecOptions{
		DefaultMapType:   reflect.TypeFor[map[string]any](),
		IntDec:           cbor.IntDecConvertSignedOrFail,
		MaxNestedLevels:  32,
		MaxArrayElements: 131072,
		MaxMapPairs:      131072,
	}.DecMode()
	if err != nil {
		panic(fmt.Sprintf("stream: init cbor decoder: %v", err))
	}
}

// EncodeCBORFrame serializa qualquer valor em CBOR precedido por 4 bytes (uint32 BigEndian)
// indicando o tamanho exato do bloco. Assim quem lê sabe exatamente quando a mensagem chegou inteira.
func EncodeCBORFrame(v any, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPayloadBytes
	}

	payload, err := cborEnc.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("stream: marshal cbor: %w", err)
	}
	if int64(len(payload)) > maxBytes {
		return nil, ErrPayloadTooLarge
	}

	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	copy(frame[4:], payload)
	return frame, nil
}

// writeCBORFrame grava um frame CBOR completo no buffer de saída e faz Flush imediato.
func writeCBORFrame(w *bufio.Writer, v any, maxBytes int64) error {
	frame, err := EncodeCBORFrame(v, maxBytes)
	if err != nil {
		return err
	}
	return writeRawFrame(w, frame)
}

func writeRawFrame(w *bufio.Writer, frame []byte) error {
	if _, err := w.Write(frame); err != nil {
		return fmt.Errorf("stream: write cbor frame: %w", err)
	}
	if err := w.Flush(); err != nil {
		return fmt.Errorf("stream: flush cbor frame: %w", err)
	}
	return nil
}

// DecodeCBORFrame lê [4 bytes de tamanho] + [todos os bytes do bloco CBOR] usando io.ReadFull.
// Se os pacotes chegarem fragmentados pela rede, io.ReadFull aguarda no buffer até 100% dos bytes
// chegarem antes de decodificar, evitando leitura pela metade ou mistura com a próxima mensagem.
func DecodeCBORFrame(r io.Reader, dst any, maxBytes int64) error {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPayloadBytes
	}

	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return err // io.EOF limpo quando a stream fecha sem novos frames
	}

	size := binary.BigEndian.Uint32(lenBuf[:])
	if size == 0 {
		return ErrEmptyPayload
	}
	if int64(size) > maxBytes {
		return ErrPayloadTooLarge
	}

	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			return io.ErrUnexpectedEOF
		}
		return fmt.Errorf("stream: read cbor frame body: %w", err)
	}

	if err := cborDec.Unmarshal(buf, dst); err != nil {
		return fmt.Errorf("stream: unmarshal cbor: %w", err)
	}
	return nil
}

// PackJSON recebe o JSON puro enviado pelo cliente (ex: {"x":3,"y":40}),
// injeta automaticamente o Header da stream e devolve tanto o *Packet quanto
// o frame CBOR já pronto para ser transmitido para 1 ou N clientes.
func PackJSON(h Header, rawJSON []byte, maxBytes int64) (*Packet, []byte, error) {
	if h.Type == "" {
		return nil, nil, ErrEmptyStreamType
	}
	if len(bytes.TrimSpace(rawJSON)) == 0 {
		return nil, nil, ErrEmptyPayload
	}

	data, err := parseJSONValue(rawJSON)
	if err != nil {
		return nil, nil, fmt.Errorf("stream: invalid client json: %w", err)
	}

	if h.SentAt == 0 {
		h.SentAt = time.Now().UnixMilli()
	}

	pkt := &Packet{
		Header: h,
		Data:   data,
	}

	frame, err := EncodeCBORFrame(pkt, maxBytes)
	if err != nil {
		return nil, nil, err
	}

	return pkt, frame, nil
}

// DataJSON converte o campo Data de um Packet recebido em CBOR de volta para JSON,
// caso a aplicação cliente na ponta final queira consumir JSON diretamente.
func (p *Packet) DataJSON() ([]byte, error) {
	return json.Marshal(p.Data)
}

func parseJSONValue(rawJSON []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(rawJSON))
	dec.UseNumber()

	var val any
	if err := dec.Decode(&val); err != nil {
		return nil, err
	}
	return normalizeJSONNumbers(val), nil
}

// normalizeJSONNumbers preserva inteiros como int64 (que ficam minúsculos em CBOR, ex: 1 byte para 0..23)
// e números com casas decimais como float64.
func normalizeJSONNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	case map[string]any:
		for k, item := range x {
			x[k] = normalizeJSONNumbers(item)
		}
		return x
	case []any:
		for i, item := range x {
			x[i] = normalizeJSONNumbers(item)
		}
		return x
	default:
		return v
	}
}

// inboundReader mantém o buffer contínuo da stream e um json.Decoder persistente.
// Isso garante que:
// 1) Se um JSON chegar quebrado em vários pacotes QUIC, ele espera o fechamento ('}' / ']') antes de retornar.
// 2) Se 2 JSONs chegarem colados no mesmo pacote, ele entrega o 1º inteiro e preserva o 2º no buffer.
// 3) Se o cliente tentar mandar um JSON infinito sem fechar '}', quotaReader bloqueia ao atingir maxPayload.
type inboundReader struct {
	bufReader  *bufio.Reader
	quota      *quotaReader
	jsonDec    *json.Decoder
	maxPayload int64
}

func newInboundReader(r io.Reader, maxPayload int64) *inboundReader {
	if maxPayload <= 0 {
		maxPayload = DefaultMaxPayloadBytes
	}
	br := bufio.NewReaderSize(r, DefaultBufferSize)
	qr := &quotaReader{r: br, remaining: maxPayload}
	dec := json.NewDecoder(qr)
	return &inboundReader{
		bufReader:  br,
		quota:      qr,
		jsonDec:    dec,
		maxPayload: maxPayload,
	}
}

func (in *inboundReader) readNextJSON() ([]byte, error) {
	in.quota.Reset(in.maxPayload)

	var raw json.RawMessage
	if err := in.jsonDec.Decode(&raw); err != nil {
		if in.quota.exceeded {
			return nil, ErrPayloadTooLarge
		}
		return nil, err
	}
	return []byte(raw), nil
}

// readerForCBOR permite ler frames CBOR respeitando quaisquer bytes já pré-carregados no json.Decoder/bufio.Reader.
func (in *inboundReader) readCBORPacket() (*Packet, error) {
	combined := io.MultiReader(in.jsonDec.Buffered(), in.bufReader)
	var pkt Packet
	if err := DecodeCBORFrame(combined, &pkt, in.maxPayload); err != nil {
		return nil, err
	}
	// Ressincroniza o decoder sobre o bufReader após leitura binária
	in.quota = &quotaReader{r: in.bufReader, remaining: in.maxPayload}
	in.jsonDec = json.NewDecoder(in.quota)
	return &pkt, nil
}

type quotaReader struct {
	r         io.Reader
	remaining int64
	exceeded  bool
}

func (q *quotaReader) Reset(limit int64) {
	q.remaining = limit
	q.exceeded = false
}

func (q *quotaReader) Read(p []byte) (int, error) {
	if q.remaining <= 0 {
		q.exceeded = true
		return 0, ErrPayloadTooLarge
	}
	if int64(len(p)) > q.remaining {
		p = p[:q.remaining]
	}
	n, err := q.r.Read(p)
	q.remaining -= int64(n)
	return n, err
}
