package main

// EstimateTokens is a shared chars/4 heuristic used by chat and compact.
// Good enough for compaction triggers until a real tokenizer is wired.
func EstimateTokens(text string) int {
	n := len(text)
	if n == 0 {
		return 0
	}
	est := (n + 3) / 4
	if est < 1 {
		return 1
	}
	return est
}
