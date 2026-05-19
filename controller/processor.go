package controller

import (
	"nura-mobility-client/models"

	"go.uber.org/zap"
)

// MessageOrderManager maintains the ordered reconstruction of the message stream.
//
// Core invariant: expectedCounter always points to the next counter we need to
// print. Messages are printed exactly once, in strictly increasing counter order.
type MessageOrderManager struct {
	expectedCounter int
	printedHistory  map[int]bool                 // counters we have already printed
	pendingMessages map[int]models.ServerMessage // received out-of-order, waiting for their turn
	log             *zap.Logger
}

// NewMessageOrderManager creates a ready-to-use MessageOrderManager.
func NewMessageOrderManager(logger *zap.Logger) *MessageOrderManager {
	return &MessageOrderManager{
		expectedCounter: 1,
		printedHistory:  make(map[int]bool),
		pendingMessages: make(map[int]models.ServerMessage),
		log:             logger,
	}
}

// ProcessIncomingMessage handles a single WebSocket echo.
// It classifies the message into one of three cases:
//
//	CASE A — counter == expected: print immediately and drain the pending queue.
//	CASE B — counter > expected:  gap detected, store in pending for later.
//	CASE C — counter < expected:  late duplicate, safely ignored.
//
// Returns true if a gap was detected (caller may want to trigger recovery).
func (m *MessageOrderManager) ProcessIncomingMessage(message models.ServerMessage) bool {
	switch {
	case message.Counter == m.expectedCounter:
		m.printAndAdvance("websocket", "recieved normally ", message)
		return false

	case message.Counter > m.expectedCounter:
		m.log.Warn("gap detected, queuing this message",
			zap.Int("expected", m.expectedCounter),
			zap.Int("received", message.Counter),
		)
		m.pendingMessages[message.Counter] = message
		return true // signal: caller should call RecoverGap

	default:
		m.log.Warn("duplicate message(ignored)",
			zap.Int("counter", message.Counter),
			zap.Int("expected", m.expectedCounter),
		)
		return false
	}
}

// printAndAdvance prints a message, marks it as printed, advances expectedCounter,
// and drains any consecutive messages waiting in the pending queue.
func (m *MessageOrderManager) printAndAdvance(source, label string, message models.ServerMessage) {
	if m.printedHistory[message.Counter] {
		return
	}

	m.log.Info("message printed",
		zap.String("source", source),
		zap.String("label", label),
		zap.Int("counter", message.Counter),
		zap.String("echo", message.EchoMessage),
		zap.Int64("ts", message.Timestamp),
	)

	m.printedHistory[message.Counter] = true
	m.expectedCounter = message.Counter + 1

	// Drain the pending queue: print any consecutive messages we already have.
	for {
		next, exists := m.pendingMessages[m.expectedCounter]
		if !exists {
			break
		}
		delete(m.pendingMessages, m.expectedCounter)
		if !m.printedHistory[next.Counter] {
			m.log.Info("message printed",
				zap.String("source", "queue"),
				zap.String("label", "message was stored in a queue"),
				zap.Int("counter", next.Counter),
				zap.String("echo", next.EchoMessage),
				zap.Int64("ts", next.Timestamp),
			)
			m.printedHistory[next.Counter] = true
		}
		m.expectedCounter++
	}
}

// GetExpectedCounter returns the next counter value we are waiting for.
func (m *MessageOrderManager) GetExpectedCounter() int {
	return m.expectedCounter
}

// GetPrintedCount returns how many messages have been printed so far.
func (m *MessageOrderManager) GetPrintedCount() int {
	return len(m.printedHistory)
}
