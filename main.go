package main

import (
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/nats-io/nats.go"
)

// Definição das structs para comunicação (mesmas do Auth Service)
type AuthRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
	ClientID string `json:"client_id"`
}

type AuthResponse struct {
	Allowed bool   `json:"allowed"`
	Reason  string `json:"reason"`
}

// Hook personalizado
type NatsAuthHook struct {
	mqtt.HookBase
	Nats *nats.Conn
}

func (h *NatsAuthHook) ID() string {
	return "nats-auth-hook"
}

func (h *NatsAuthHook) Provides(b byte) bool {
	return b == mqtt.OnConnect || b == mqtt.OnConnectAuthenticate
}

func (h *NatsAuthHook) OnConnect(cl *mqtt.Client, pk packets.Packet) error {
	req := AuthRequest{
		Username: string(pk.Connect.Username),
		Password: string(pk.Connect.Password),
		ClientID: cl.ID,
	}
	data, _ := json.Marshal(req)

	msg, err := h.Nats.Request("sys.auth.login", data, 2*time.Second)
	if err != nil {
		log.Printf("Erro de comunicação com Auth Service: %v", err)
		return packets.ErrServerUnavailable
	}

	var resp AuthResponse
	if err := json.Unmarshal(msg.Data, &resp); err != nil {
		return packets.ErrServerUnavailable
	}

	if resp.Allowed {
		return nil
	}

	return packets.ErrBadUsernameOrPassword
}

func (h *NatsAuthHook) OnConnectAuthenticate(cl *mqtt.Client, pk packets.Packet) bool {
	// A autenticação já foi feita no OnConnect via NATS
	// Retorna true para confirmar que o cliente está autenticado
	return true
}

func main() {
	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Fatal("Não foi possível conectar ao NATS:", err)
	}
	defer nc.Close()

	server := mqtt.New(nil)

	err = server.AddHook(&NatsAuthHook{Nats: nc}, nil)
	if err != nil {
		log.Fatal(err)
	}

	tcp := listeners.NewTCP(listeners.Config{ID: "t1", Address: ":1883"})
	if err := server.AddListener(tcp); err != nil {
		log.Fatal(err)
	}

	log.Println("📡 Broker MQTT rodando com Autenticação via NATS...")
	if err := server.Serve(); err != nil {
		log.Fatal(err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	log.Println("Encerrando broker MQTT...")
	if err := server.Close(); err != nil {
		log.Printf("Erro ao encerrar servidor: %v", err)
	}
}
