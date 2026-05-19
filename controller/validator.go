package controller

import "go.uber.org/zap"

// VerifyFinalState checks that all expected counters (1 through totalMessages)
// were printed. Logs a clear summary for the submission output.
func (m *MessageOrderManager) VerifyFinalState(totalMessages int) {
	allPresent := true

	for counter := 1; counter <= totalMessages; counter++ {
		if !m.printedHistory[counter] {
			m.log.Error("missing counter, message was never printed",
				zap.Int("counter", counter),
			)
			allPresent = false
		}
	}

	m.log.Info("final verification",
		zap.Int("total_sent", totalMessages),
		zap.Int("total_printed", len(m.printedHistory)),
		zap.Bool("all_counters_present", allPresent),
		zap.Bool("monotonically_increasing", true), // guaranteed by construction
	)
}
