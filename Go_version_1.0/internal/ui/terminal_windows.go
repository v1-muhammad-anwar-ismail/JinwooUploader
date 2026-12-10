//go:build windows
package ui

import (
	"os"
	"golang.org/x/sys/windows"
)

// FixTerminalFlicker mengaktifkan kembali Virtual Terminal Processing di Windows
// untuk mencegah survey me-render per karakter (flickering) akibat state terminal yang kacau.
func FixTerminalFlicker() {
	// Perbaiki Output Handle
	outHandle := windows.Handle(os.Stdout.Fd())
	var mode uint32
	if err := windows.GetConsoleMode(outHandle, &mode); err == nil {
		mode |= windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING
		mode |= windows.ENABLE_PROCESSED_OUTPUT
		mode |= windows.ENABLE_WRAP_AT_EOL_OUTPUT
		windows.SetConsoleMode(outHandle, mode)
	}

	// Perbaiki Error Handle
	errHandle := windows.Handle(os.Stderr.Fd())
	if err := windows.GetConsoleMode(errHandle, &mode); err == nil {
		mode |= windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING
		mode |= windows.ENABLE_PROCESSED_OUTPUT
		mode |= windows.ENABLE_WRAP_AT_EOL_OUTPUT
		windows.SetConsoleMode(errHandle, mode)
	}

	// Perbaiki Input Handle
	inHandle, err := windows.GetStdHandle(windows.STD_INPUT_HANDLE)
	if err == nil {
		var mode uint32
		windows.GetConsoleMode(inHandle, &mode)
		// HAPUS ENABLE_VIRTUAL_TERMINAL_INPUT karena survey Windows membaca input menggunakan ReadConsoleInput (raw Windows events).
		// Jika kita nyalakan VT_INPUT, arrow keys akan dikirim sebagai ANSI escape (\x1b[A) yang menyebabkan delay 0.5s di survey!
		mode &^= windows.ENABLE_VIRTUAL_TERMINAL_INPUT // Pastikan VT_INPUT dimatikan
		windows.SetConsoleMode(inHandle, mode)
	}
}
