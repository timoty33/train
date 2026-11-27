package stream

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

// slowChunkReader simula pacotes QUIC chegando picados na placa de rede (ex: 3 em 3 bytes)
// para provar que o buffer nunca lê nem executa uma mensagem pela metade.
type slowChunkReader struct {
	data      []byte
	pos       int
	chunkSize int
}

func (r *slowChunkReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	end := r.pos + r.chunkSize
	if end > len(r.data) {
		end = len(r.data)
	}
	if end-r.pos > len(p) {
		end = r.pos + len(p)
	}
	n := copy(p, r.data[r.pos:end])
	r.pos += n
	return n, nil
}

func TestJSONToCBORWithFragmentedAndGluedMessages(t *testing.T) {
	// Simula o cliente do Bloco de Notas enviando 2 atualizações de cursor coladas,
	// mas chegando na rede em pedacinhos de apenas 3 bytes por vez!
	clientWireInput := []byte(`{"line":3,"col":40}{"line":4,"col":41}`)

	in := newInboundReader(&slowChunkReader{
		data:      clientWireInput,
		chunkSize: 3,
	}, DefaultMaxPayloadBytes)

	streamHeader := Header{
		Type:     "cursor",
		Session:  "coordenadas",
		SenderID: "client_a1b2",
	}

	var outboundWire bytes.Buffer

	// 1ª mensagem lida e empacotada com Header em CBOR
	raw1, err := in.readNextJSON()
	if err != nil {
		t.Fatalf("read 1st json: %v", err)
	}
	_, frame1, err := PackJSON(streamHeader, raw1, DefaultMaxPayloadBytes)
	if err != nil {
		t.Fatalf("pack 1st json: %v", err)
	}
	outboundWire.Write(frame1)

	// 2ª mensagem lida do mesmo buffer contínuo e empacotada com Header em CBOR
	raw2, err := in.readNextJSON()
	if err != nil {
		t.Fatalf("read 2nd json: %v", err)
	}
	_, frame2, err := PackJSON(streamHeader, raw2, DefaultMaxPayloadBytes)
	if err != nil {
		t.Fatalf("pack 2nd json: %v", err)
	}
	outboundWire.Write(frame2)

	// Agora simula o outro cliente recebendo os 2 frames CBOR também picados de 2 em 2 bytes!
	outReader := newInboundReader(&slowChunkReader{
		data:      outboundWire.Bytes(),
		chunkSize: 2,
	}, DefaultMaxPayloadBytes)

	pkt1, err := outReader.readCBORPacket()
	if err != nil {
		t.Fatalf("decode 1st cbor packet: %v", err)
	}
	if pkt1.Header.Type != "cursor" || pkt1.Header.Session != "coordenadas" || pkt1.Header.SenderID != "client_a1b2" {
		t.Fatalf("unexpected header in pkt1: %+v", pkt1.Header)
	}
	coords1, ok := pkt1.Data.(map[string]any)
	if !ok || coords1["line"] != int64(3) || coords1["col"] != int64(40) {
		t.Fatalf("unexpected data in pkt1: %#v", pkt1.Data)
	}

	pkt2, err := outReader.readCBORPacket()
	if err != nil {
		t.Fatalf("decode 2nd cbor packet: %v", err)
	}
	coords2, ok := pkt2.Data.(map[string]any)
	if !ok || coords2["line"] != int64(4) || coords2["col"] != int64(41) {
		t.Fatalf("unexpected data in pkt2: %#v", pkt2.Data)
	}

	// Confirma que DataJSON devolve JSON válido caso a outra ponta consuma JSON
	jsonBack, err := pkt2.DataJSON()
	if err != nil {
		t.Fatalf("DataJSON failed: %v", err)
	}
	if string(jsonBack) != `{"col":41,"line":4}` {
		t.Fatalf("unexpected DataJSON: %s", string(jsonBack))
	}
}

func TestTruncatedFrameNeverExecutes(t *testing.T) {
	_, frame, err := PackJSON(Header{Type: "cursor"}, []byte(`{"x":10,"y":20}`), DefaultMaxPayloadBytes)
	if err != nil {
		t.Fatalf("PackJSON: %v", err)
	}

	// Corta o frame CBOR na metade (simulando queda de conexão no meio do envio)
	cutFrame := frame[:len(frame)/2]
	var dst Packet
	err = DecodeCBORFrame(bytes.NewReader(cutFrame), &dst, DefaultMaxPayloadBytes)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected io.ErrUnexpectedEOF for half packet, got: %v", err)
	}
}

func TestQuotaRejectsOversizedUnclosedJSON(t *testing.T) {
	// Cliente malicioso envia JSON maior que o limite de 32 bytes sem fechar '}'
	in := newInboundReader(bytes.NewReader([]byte(`{"texto":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa`)), 32)
	_, err := in.readNextJSON()
	if !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge, got: %v", err)
	}
}
