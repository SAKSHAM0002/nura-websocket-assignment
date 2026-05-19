package main

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"nura-mobility-client/controller"
	"nura-mobility-client/gateway"
	"nura-mobility-client/models"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
	"gopkg.in/yaml.v3"
)

func startReceiver(connection *websocket.Conn, messageOrderManager *controller.MessageOrderManager, logger *zap.Logger, gatewayClient *gateway.Gateway) {
	go func() {
		for {
			_, messageBytes, err := connection.ReadMessage()

			if err != nil {
				logger.Warn("receiver stopped", zap.Error(err))
				return
			}

			var message models.ServerMessage

			if err := json.Unmarshal(messageBytes, &message); err != nil {
				logger.Error("failed to parse websocket message", zap.Error(err))
				continue
			}

			logger.Info("webSocket echo received",
				zap.Int(
					"counter",
					message.Counter,
				),
			)

			gapDetected := messageOrderManager.ProcessIncomingMessage(message)

			if gapDetected {
				messageOrderManager.RecoverGap(gatewayClient)
			}
		}
	}()
}

func connectWebSocket(connection *websocket.Conn, messageOrderManager *controller.MessageOrderManager, logger *zap.Logger, gatewayClient *gateway.Gateway) *websocket.Conn {
	for {
		connection, err := gatewayClient.EstablishWebSocketConnection()

		if err != nil {
			logger.Warn("websocket reconnect failed — retrying", zap.Error(err))
			time.Sleep(2 * time.Second)
			continue
		}

		logger.Info("websocket connected")

		startReceiver(connection, messageOrderManager, logger, gatewayClient)
		return connection
	}
}

func sendMessages(
	connection *websocket.Conn,
	configuration *models.Config,
	logger *zap.Logger,
	messageOrderManager *controller.MessageOrderManager,
	gatewayClient *gateway.Gateway,
	sendDelay time.Duration,
	writeTimeout time.Duration,
) *websocket.Conn {

	messageCounter := 1

	for messageCounter <= configuration.ClientConfig.TotalMessages {

		payload := fmt.Sprintf("ping %d", messageCounter)

		logger.Info("Sending message",
			zap.Int(
				"seq",
				messageCounter,
			),
			zap.String(
				"payload",
				payload,
			),
		)

		if err := connection.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {

			logger.Error("setWriteDeadline failed", zap.Error(err))

			connection = connectWebSocket(connection, messageOrderManager, logger, gatewayClient)
			continue
		}

		err := connection.WriteMessage(websocket.TextMessage, []byte(payload))

		connection.SetWriteDeadline(time.Time{})

		if err != nil {
			logger.Warn("write failed, reconnecting...",
				zap.Int(
					"seq",
					messageCounter,
				),
				zap.Error(err),
			)

			connection.Close()

			connection = connectWebSocket(connection, messageOrderManager, logger, gatewayClient)
			continue
		}

		messageCounter++

		time.Sleep(sendDelay)
	}

	return connection
}

func main() {

	// Initialize logger
	logger, err := zap.NewDevelopment()

	if err != nil {
		panic(err)
	}

	defer logger.Sync()

	// Load config file from yaml
	configFile, err := os.ReadFile("config/config.yaml")

	if err != nil {
		logger.Fatal("failed to read config file", zap.Error(err))
	}

	var configuration models.Config

	if err := yaml.Unmarshal(configFile, &configuration); err != nil {
		logger.Fatal("failed to parse config file", zap.Error(err))
	}

	logger.Info("configuration loaded",
		zap.String(
			"base_url",
			configuration.Server.BaseURL,
		),
		zap.Int(
			"total_messages",
			configuration.ClientConfig.TotalMessages,
		),
	)

	// Health Check
	gatewayClient := gateway.NewGateway(&configuration)

	if err := gatewayClient.HealthCheck(); err != nil {
		logger.Fatal("health check failed", zap.Error(err))
	}

	logger.Info("health check passed successfully")

	// Reset Server State
	if err := gatewayClient.ResetServerState(); err != nil {
		logger.Fatal("server reset failed", zap.Error(err))
	}

	logger.Info("server state successfully reset")

	// Initialize Message order manager
	messageOrderManager := controller.NewMessageOrderManager(logger)

	// Delay between 2 consecutive messages to be sent by the client
	sendDelay := time.Duration(configuration.ClientConfig.SendDelayMilliseconds) * time.Millisecond

	// Timeout for the message sent over the network(The message should be sent to the server's network side within 5 seconds)
	writeTimeout := 5 * time.Second

	// WebSocket connection helper
	var connection *websocket.Conn

	// Initial WebSocket connect
	connection = connectWebSocket(connection, messageOrderManager, logger, gatewayClient)
	defer connection.Close()

	// Send messages
	connection = sendMessages(
		connection,
		&configuration,
		logger,
		messageOrderManager,
		gatewayClient,
		sendDelay,
		writeTimeout,
	)

	// Allow delayed websocket frames to arrive
	logger.Info("waiting for delayed websocket frames")

	time.Sleep(5 * time.Second)

	// Final recovery sweep
	logger.Info("send loop complete, performing final recovery sweep")

	messageOrderManager.RecoverGap(gatewayClient)

	// Verification
	messageOrderManager.VerifyFinalState(
		configuration.ClientConfig.TotalMessages,
	)

	// Close websocket
	closeMsg := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "all messages processed")
	connection.SetWriteDeadline(time.Now().Add(writeTimeout))
	connection.WriteMessage(websocket.CloseMessage, closeMsg)

	logger.Info("process completed successfully")
}
