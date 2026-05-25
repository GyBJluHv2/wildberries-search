package normalize

import "strings"

// Query maps visually equal search phrases to the same key.
func Query(s string) string {
	return strings.ToLower(strings.Join(strings.Fields(s), " "))
}
