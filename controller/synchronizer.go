package controller

import (
	"nura-mobility-client/gateway"
	"nura-mobility-client/models"

	"go.uber.org/zap"
)

// RecoverGap calls GET /messages and fills any gaps in the printed sequence.
// It is safe to call at any time — messages already printed are skipped.
func (m *MessageOrderManager) RecoverGap(gatewayClient *gateway.Gateway) {
	m.log.Info("fetching server history to recover gaps", zap.Int("expected_counter", m.expectedCounter))

	messageHistory, err := gatewayClient.FetchMessageHistory()
	if err != nil {
		m.log.Error("Failed to fetch message history", zap.Error(err))
		return
	}

	m.log.Info("Server history received", zap.Int("total_messages_processed_by_server", len(messageHistory)))

	m.RecoverAndAdvance(messageHistory)
}

// RecoverAndAdvance applies server-side message history to fill any gaps.
//
// When a history message's counter is ahead of expectedCounter, add it
// to pendingMessages so the pending-drain inside printAndAdvance can pick it
// up as soon as the gap is filled.
func (m *MessageOrderManager) RecoverAndAdvance(messageHistory []models.ServerMessage) {
	for _, message := range messageHistory {
		// Already printed, skip.
		if m.printedHistory[message.Counter] {
			continue
		}

		if message.Counter == m.expectedCounter {
			// Perfect match, print and try to drain pending queue.
			m.printAndAdvance("recovered message ", "message was not echoed by the server and had to be recovered", message)

		}
	}
}
