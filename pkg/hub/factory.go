package hub

import (
	"time"

	"github.com/timoty33/train/pkg/utils"

	wt "github.com/quic-go/webtransport-go"
)

func NewHub() *Hub {
	return &Hub{id: utils.AleatorioHex(4), clientes: map[string]*Client{}}
}

func NewClient(h *Hub, s *wt.Session, a string) *Client {
	client := &Client{Id: utils.AleatorioHex(4), session: s, Addr: a, ConnectedAt: time.Now()}

	h.Add(client)

	return client
}
