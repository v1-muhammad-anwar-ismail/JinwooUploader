//go:build !windows
package ui

// FixTerminalFlicker pada OS selain Windows tidak perlu melakukan apa-apa
// karena sistem POSIX (Linux/Mac) selalu menggunakan ANSI escape codes secara native.
func FixTerminalFlicker() {
	// No-op
}
