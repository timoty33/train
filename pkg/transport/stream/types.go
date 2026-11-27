package stream

import (
	"bufio"
	"time"

	wt "github.com/quic-go/webtransport-go"
)

// Mode define na configuração declarativa do train se a stream é unidirecional ou bidirecional.
type Mode string

const (
	ModeUni  Mode = "uni"
	ModeBidi Mode = "bidi"
)

// Config representa a definição de uma stream vinda da configuração JSON do usuário
// (ex: type: "cursor" dentro da session "coordenadas").
type Config struct {
	Type            string `json:"type"`                        // Identificador de negócio da stream (ex: "cursor")
	Mode            Mode   `json:"mode,omitempty"`              // "uni" ou "bidi"
	Persistent      bool   `json:"persistent,omitempty"`        // true = stream contínua aberta; false = 1 envio por stream
	MaxPayloadBytes int64  `json:"max_payload_bytes,omitempty"` // Limite opcional por mensagem (0 = DefaultMaxPayloadBytes)
}

// Header é o cabeçalho injetado automaticamente pelo train em cada mensagem/stream.
// Usa tags keyasint no CBOR para ocupar poucos bytes na rede e manter JSON legível.
type Header struct {
	Type     string            `cbor:"1,keyasint" json:"type"`                          // Tipo da regra de negócio (ex: "cursor")
	Session  string            `cbor:"2,keyasint,omitempty" json:"session,omitempty"`   // Nome da session na config (ex: "coordenadas")
	SenderID string            `cbor:"3,keyasint,omitempty" json:"sender_id,omitempty"` // ID do Client que originou o dado
	TargetID string            `cbor:"4,keyasint,omitempty" json:"target_id,omitempty"` // Vazio = broadcast; preenchido = destino único
	SentAt   int64             `cbor:"5,keyasint,omitempty" json:"sent_at,omitempty"`   // Timestamp Unix em milissegundos
	Meta     map[string]string `cbor:"6,keyasint,omitempty" json:"meta,omitempty"`      // Metadados extras opcionais
}

// Packet é o envelope binário CBOR que o train monta ao juntar o Header da stream
// com o dado enviado pelo cliente, pronto para entregar aos outros clientes.
type Packet struct {
	Header Header `cbor:"1,keyasint" json:"header"`
	Data   any    `cbor:"2,keyasint" json:"data"`
}

// SendUniStream representa uma stream unidirecional aberta para ENVIAR dados (*wt.SendStream).
type SendUniStream struct {
	ID         int64     `json:"id"`
	Header     Header    `json:"header"`
	CreatedAt  time.Time `json:"created_at"`
	maxPayload int64
	writer     *bufio.Writer
	raw        *wt.SendStream
}

// ReceiveUniStream representa uma stream unidirecional aceita para RECEBER dados (*wt.ReceiveStream).
type ReceiveUniStream struct {
	ID        int64     `json:"id"`
	Header    Header    `json:"header"`
	CreatedAt time.Time `json:"created_at"`
	in        *inboundReader
	raw       *wt.ReceiveStream
}

// SendBidiStream representa uma stream bidirecional iniciada localmente para ENVIAR dados
// em CBOR com Header injetado e ler respostas na mesma stream (*wt.Stream).
type SendBidiStream struct {
	ID         int64     `json:"id"`
	Header     Header    `json:"header"`
	CreatedAt  time.Time `json:"created_at"`
	maxPayload int64
	writer     *bufio.Writer
	in         *inboundReader
	raw        *wt.Stream
}

// ReceiveBidiStream representa uma stream bidirecional aceita pelo train para RECEBER
// o JSON puro do cliente naquela stream específica e responder quando necessário (*wt.Stream).
type ReceiveBidiStream struct {
	ID         int64     `json:"id"`
	Header     Header    `json:"header"`
	CreatedAt  time.Time `json:"created_at"`
	maxPayload int64
	in         *inboundReader
	writer     *bufio.Writer
	raw        *wt.Stream
}
