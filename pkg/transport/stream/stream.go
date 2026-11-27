package stream

import (
	"time"

	wt "github.com/quic-go/webtransport-go"
)

// ============================================================================
// SendUniStream — envia pacotes CBOR com Header injetado automaticamente
// ============================================================================

// SendJSON recebe o JSON puro da regra de negócio, injeta o Header desta stream,
// codifica tudo em CBOR ([4B tamanho] + [CBOR]) e faz Flush para a rede.
func (s *SendUniStream) SendJSON(rawJSON []byte) error {
	_, frame, err := PackJSON(s.Header, rawJSON, s.maxPayload)
	if err != nil {
		return err
	}
	return writeRawFrame(s.writer, frame)
}

// SendPacket envia um Packet em CBOR, preenchendo o Header da stream caso não informado.
func (s *SendUniStream) SendPacket(pkt Packet) error {
	if pkt.Header.Type == "" {
		pkt.Header = s.Header
	}
	if pkt.Header.SentAt == 0 {
		pkt.Header.SentAt = time.Now().UnixMilli()
	}
	return writeCBORFrame(s.writer, pkt, s.maxPayload)
}

// WriteCBORFrame envia um frame CBOR já codificado por PackJSON / ReadAndPack
// (ideal para broadcast: codifica 1 única vez e escreve direto em N clientes).
func (s *SendUniStream) WriteCBORFrame(frame []byte) error {
	return writeRawFrame(s.writer, frame)
}

func (s *SendUniStream) SetMaxPayloadBytes(n int64) {
	if n > 0 {
		s.maxPayload = n
	}
}

func (s *SendUniStream) Write(p []byte) (int, error) {
	return s.writer.Write(p)
}

func (s *SendUniStream) Flush() error {
	return s.writer.Flush()
}

func (s *SendUniStream) Close() error {
	if err := s.writer.Flush(); err != nil {
		return err
	}
	return s.raw.Close()
}

func (s *SendUniStream) CancelWrite(code wt.StreamErrorCode) {
	s.raw.CancelWrite(code)
}

func (s *SendUniStream) SetWriteDeadline(t time.Time) error {
	return s.raw.SetWriteDeadline(t)
}

// ============================================================================
// ReceiveUniStream — recebe JSON puro do cliente (ou CBOR) com buffer seguro
// ============================================================================

// ReadClientJSON lê 1 objeto JSON completo enviado pelo cliente nesta stream
// (aguardando no buffer se vier fragmentado e sem misturar com o próximo envio).
func (s *ReceiveUniStream) ReadClientJSON() ([]byte, error) {
	return s.in.readNextJSON()
}

// ReadAndPack lê o JSON puro enviado pelo cliente, injeta automaticamente o Header
// desta stream (Type, Session, SenderID...) e já devolve o *Packet e os bytes CBOR
// prontos para repassar aos outros clientes.
func (s *ReceiveUniStream) ReadAndPack() (*Packet, []byte, error) {
	rawJSON, err := s.in.readNextJSON()
	if err != nil {
		return nil, nil, err
	}
	return PackJSON(s.Header, rawJSON, s.in.maxPayload)
}

// ReadPacket lê 1 Packet completo já codificado em CBOR ([4B tamanho] + [CBOR]).
func (s *ReceiveUniStream) ReadPacket() (*Packet, error) {
	return s.in.readCBORPacket()
}

func (s *ReceiveUniStream) SetMaxPayloadBytes(n int64) {
	if n > 0 {
		s.in.maxPayload = n
	}
}

func (s *ReceiveUniStream) Read(p []byte) (int, error) {
	return s.in.bufReader.Read(p)
}

func (s *ReceiveUniStream) CancelRead(code wt.StreamErrorCode) {
	s.raw.CancelRead(code)
}

func (s *ReceiveUniStream) SetReadDeadline(t time.Time) error {
	return s.raw.SetReadDeadline(t)
}

// ============================================================================
// SendBidiStream — envia em CBOR com Header injetado e lê respostas
// ============================================================================

func (s *SendBidiStream) SendJSON(rawJSON []byte) error {
	_, frame, err := PackJSON(s.Header, rawJSON, s.maxPayload)
	if err != nil {
		return err
	}
	return writeRawFrame(s.writer, frame)
}

func (s *SendBidiStream) SendPacket(pkt Packet) error {
	if pkt.Header.Type == "" {
		pkt.Header = s.Header
	}
	if pkt.Header.SentAt == 0 {
		pkt.Header.SentAt = time.Now().UnixMilli()
	}
	return writeCBORFrame(s.writer, pkt, s.maxPayload)
}

func (s *SendBidiStream) WriteCBORFrame(frame []byte) error {
	return writeRawFrame(s.writer, frame)
}

func (s *SendBidiStream) ReadPacket() (*Packet, error) {
	return s.in.readCBORPacket()
}

func (s *SendBidiStream) ReadClientJSON() ([]byte, error) {
	return s.in.readNextJSON()
}

func (s *SendBidiStream) SetMaxPayloadBytes(n int64) {
	if n > 0 {
		s.maxPayload = n
		s.in.maxPayload = n
	}
}

func (s *SendBidiStream) Write(p []byte) (int, error) {
	return s.writer.Write(p)
}

func (s *SendBidiStream) Flush() error {
	return s.writer.Flush()
}

func (s *SendBidiStream) Read(p []byte) (int, error) {
	return s.in.bufReader.Read(p)
}

// Close faz Flush do buffer de escrita e fecha o lado de envio (FIN), mantendo leitura aberta.
func (s *SendBidiStream) Close() error {
	if err := s.writer.Flush(); err != nil {
		return err
	}
	return s.raw.Close()
}

func (s *SendBidiStream) CancelWrite(code wt.StreamErrorCode) {
	s.raw.CancelWrite(code)
}

func (s *SendBidiStream) CancelRead(code wt.StreamErrorCode) {
	s.raw.CancelRead(code)
}

func (s *SendBidiStream) SetDeadline(t time.Time) error {
	return s.raw.SetDeadline(t)
}

// ============================================================================
// ReceiveBidiStream — recebe JSON puro do cliente, empacota em CBOR e responde
// ============================================================================

func (s *ReceiveBidiStream) ReadClientJSON() ([]byte, error) {
	return s.in.readNextJSON()
}

func (s *ReceiveBidiStream) ReadAndPack() (*Packet, []byte, error) {
	rawJSON, err := s.in.readNextJSON()
	if err != nil {
		return nil, nil, err
	}
	return PackJSON(s.Header, rawJSON, s.in.maxPayload)
}

func (s *ReceiveBidiStream) ReadPacket() (*Packet, error) {
	return s.in.readCBORPacket()
}

func (s *ReceiveBidiStream) SendJSON(rawJSON []byte) error {
	_, frame, err := PackJSON(s.Header, rawJSON, s.maxPayload)
	if err != nil {
		return err
	}
	return writeRawFrame(s.writer, frame)
}

func (s *ReceiveBidiStream) SendPacket(pkt Packet) error {
	if pkt.Header.Type == "" {
		pkt.Header = s.Header
	}
	if pkt.Header.SentAt == 0 {
		pkt.Header.SentAt = time.Now().UnixMilli()
	}
	return writeCBORFrame(s.writer, pkt, s.maxPayload)
}

func (s *ReceiveBidiStream) WriteCBORFrame(frame []byte) error {
	return writeRawFrame(s.writer, frame)
}

func (s *ReceiveBidiStream) SetMaxPayloadBytes(n int64) {
	if n > 0 {
		s.maxPayload = n
		s.in.maxPayload = n
	}
}

func (s *ReceiveBidiStream) Read(p []byte) (int, error) {
	return s.in.bufReader.Read(p)
}

func (s *ReceiveBidiStream) Write(p []byte) (int, error) {
	return s.writer.Write(p)
}

func (s *ReceiveBidiStream) Flush() error {
	return s.writer.Flush()
}

func (s *ReceiveBidiStream) Close() error {
	if err := s.writer.Flush(); err != nil {
		return err
	}
	return s.raw.Close()
}

func (s *ReceiveBidiStream) CancelRead(code wt.StreamErrorCode) {
	s.raw.CancelRead(code)
}

func (s *ReceiveBidiStream) CancelWrite(code wt.StreamErrorCode) {
	s.raw.CancelWrite(code)
}

func (s *ReceiveBidiStream) SetDeadline(t time.Time) error {
	return s.raw.SetDeadline(t)
}
