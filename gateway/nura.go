package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"time"

	"nura-mobility-client/models"

	"github.com/gorilla/websocket"
)

// Gateway handles all server communication (HTTP + WebSocket).
type Gateway struct {
	Config *models.Config
}

// NewGateway creates a new Gateway instance.
func NewGateway(configuration *models.Config) *Gateway {
	return &Gateway{Config: configuration}
}

// createHTTPClient creates a reusable HTTP client with a configured timeout.
func (gateway *Gateway) createHTTPClient() *http.Client {
	timeout := time.Duration(gateway.Config.ClientConfig.NetworkTimeoutSeconds) * time.Second
	return &http.Client{Timeout: timeout}
}

// HealthCheck validates that the server is reachable and healthy.
func (gateway *Gateway) HealthCheck() error {
	client := gateway.createHTTPClient()

	request, err := http.NewRequest(
		http.MethodGet,
		gateway.Config.Server.BaseURL+"/health",
		nil,
	)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+gateway.Config.Server.Token)

	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("health check failed with status %d", response.StatusCode)
	}
	return nil
}

// ResetServerState clears the server's message history for this token.
func (gateway *Gateway) ResetServerState() error {
	client := gateway.createHTTPClient()

	request, err := http.NewRequest(
		http.MethodPost,
		gateway.Config.Server.BaseURL+"/reset",
		nil,
	)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+gateway.Config.Server.Token)

	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("reset failed with status %d", response.StatusCode)
	}
	return nil
}

// FetchMessageHistory fetches the complete ordered message journal from the server.
// This is the authoritative source of truth, every message the server processed
// is listed here, regardless of whether the WebSocket echo was received.
func (gateway *Gateway) FetchMessageHistory() ([]models.ServerMessage, error) {
	client := gateway.createHTTPClient()

	request, err := http.NewRequest(
		http.MethodGet,
		gateway.Config.Server.BaseURL+"/messages",
		nil,
	)

	if err != nil {
		return nil, err
	}

	request.Header.Set("Authorization", "Bearer "+gateway.Config.Server.Token)

	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}

	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}

	var messagesResponse models.MessagesResponse
	if err := json.Unmarshal(body, &messagesResponse); err != nil {
		return nil, err
	}

	// Sort defensively(The response should be ordered without sorting).
	sort.Slice(messagesResponse.Messages, func(i, j int) bool {
		return messagesResponse.Messages[i].Counter < messagesResponse.Messages[j].Counter
	})

	return messagesResponse.Messages, nil
}

// EstablishWebSocket opens the WebSocket connection to the server using gorilla/websocket.
func (gateway *Gateway) EstablishWebSocketConnection() (*websocket.Conn, error) {
	dialer := websocket.Dialer{
		HandshakeTimeout: time.Duration(gateway.Config.ClientConfig.NetworkTimeoutSeconds) * time.Second,
	}

	connection, _, err := dialer.Dial(
		gateway.Config.Server.WebsocketURL,
		nil,
	)

	if err != nil {
		return nil, err
	}

	return connection, nil
}
