package models

// ServerMessage represents the WebSocket echo payload the server returns.
type ServerMessage struct {
	EchoMessage string `json:"echo_message"`
	Counter     int    `json:"counter"`
	Timestamp   int64  `json:"ts"`
}

// MessagesResponse maps the GET /messages API response.
type MessagesResponse struct {
	Messages []ServerMessage `json:"messages"`
}

// Config maps the YAML configuration file.
type Config struct {
	Server struct {
		BaseURL      string `yaml:"base_url"`
		WebsocketURL string `yaml:"websocket_url"`
		Token        string `yaml:"token"`
	} `yaml:"server"`

	ClientConfig struct {
		TotalMessages              int `yaml:"total_messages"`
		ReceiveTimeoutMilliseconds int `yaml:"receive_timeout_milliseconds"`
		NetworkTimeoutSeconds      int `yaml:"network_timeout_seconds"`
		SendDelayMilliseconds      int `yaml:"send_delay_milliseconds"`
	} `yaml:"client_config"`
}
