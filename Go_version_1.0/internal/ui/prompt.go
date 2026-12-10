package ui

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"jinwoo-uploader/internal/config"

	"github.com/AlecAivazis/survey/v2"
	"github.com/fatih/color"
)

// Tema warna Cyberpunk
var (
	Cyan    = color.New(color.FgCyan).SprintFunc()
	HiCyan  = color.New(color.FgHiCyan).SprintFunc()
	Tosca   = color.New(color.FgHiGreen).SprintFunc() // Pendekatan tosca di terminal
	Magenta = color.New(color.FgHiMagenta).SprintFunc()
)

// GetUploadConfig memunculkan prompt untuk meminta lokasi file dan target provider.
func GetUploadConfig() ([]string, []string, string, error) {
	// 1. Muat data konfigurasi aktual
	cfg, err := config.LoadConfig()
	if err != nil {
		return nil, nil, "", fmt.Errorf("gagal memuat konfigurasi provider: %w", err)
	}

	// 2. Cek apakah ada provider yang terdaftar
	if len(cfg) == 0 {
		return nil, nil, "", fmt.Errorf("belum ada provider, silakan tambahkan di menu 'Kelola Provider'")
	}

	// 3. Ekstrak kunci map menjadi daftar pilihan
	var availableProviders []string
	for k := range cfg {
		availableProviders = append(availableProviders, k)
	}

	// anonmp4 adalah provider anonim tanpa API Key, tambahkan secara otomatis
	anonExist := false
	for _, p := range availableProviders {
		if p == "anonmp4" {
			anonExist = true
			break
		}
	}
	if !anonExist {
		availableProviders = append(availableProviders, "anonmp4")
	}

	color.Cyan("\n=== PROTOKOL UPLOAD DIAKTIFKAN ===\n")
	color.HiYellow("Mode Batch: Anda dapat memasukkan hingga 25 file sekaligus.")
	color.HiYellow("Drag and drop file (bisa langsung blok banyak file dan drag sekaligus).")
	color.HiYellow("Ketik 'selesai' atau kosongkan isian lalu tekan Enter jika sudah cukup.\n")

	// 4. Tanya lokasi path file secara berulang
	var filePaths []string
	for len(filePaths) < 25 {
		i := len(filePaths) + 1
		fmt.Print(HiCyan(fmt.Sprintf("? Masukkan absolute path file [%d/25]: ", i)))
		
		reader := bufio.NewReader(os.Stdin)
		path, err := reader.ReadString('\n')
		if err != nil {
			return nil, nil, "", err
		}

		path = strings.TrimSpace(path)
		if path == "" || strings.ToLower(path) == "selesai" {
			break
		}

		// Parse the input (it might contain multiple paths separated by space)
		parsedPaths := parseMultiPaths(path)
		
		for _, p := range parsedPaths {
			if len(filePaths) >= 25 {
				break
			}
			
			// Hilangkan tanda kutip ganda atau tunggal
			p = strings.Trim(p, "\"'")

			// Verifikasi file ada
			if _, err := os.Stat(p); err != nil {
				color.Red("❌ File tidak ditemukan atau tidak dapat diakses: %s", p)
				continue
			}

			// Cek duplikat file di antrean
			isDuplicate := false
			for _, existing := range filePaths {
				if existing == p {
					isDuplicate = true
					break
				}
			}
			if !isDuplicate {
				filePaths = append(filePaths, p)
			}
		}
	}

	if len(filePaths) == 0 {
		return nil, nil, "", fmt.Errorf("tidak ada file yang dipilih untuk di-upload")
	}

	// 5. Tanya multi-select pilihan provider
	var providers []string
	prompt := &survey.MultiSelect{
		Message: Tosca("Pilih provider hosting target (gunakan [Space] untuk memilih, [Enter] untuk konfirmasi):"),
		Options: availableProviders,
	}
	err = askOne(prompt, &providers, survey.WithValidator(survey.Required))
	if err != nil {
		return nil, nil, "", err
	}

	if len(providers) == 0 {
		return nil, nil, "", fmt.Errorf("minimal satu provider harus dipilih")
	}

	// 6. Tanya opsi post-upload
	var postAction string
	postActionPrompt := &survey.Select{
		Message: Tosca("Tindakan setelah seluruh proses upload selesai (When done?):"),
		Options: []string{
			"Do nothing (Default)",
			"Shutdown PC",
			"Sleep PC",
			"Lock System",
			"Quit JinwooUploader",
		},
		Default: "Do nothing (Default)",
	}
	err = askOne(postActionPrompt, &postAction)
	if err != nil {
		return nil, nil, "", err
	}

	return filePaths, providers, postAction, nil
}

// parseMultiPaths memecah string input menjadi array path yang dipisahkan oleh spasi.
// Fungsi ini mengabaikan spasi yang berada di dalam tanda kutip ganda ("").
func parseMultiPaths(input string) []string {
	var paths []string
	var current strings.Builder
	inQuotes := false

	for _, char := range input {
		if char == '"' {
			inQuotes = !inQuotes
			// Kita biarkan kutipnya disalin ke buffer, nanti akan di-trim di luar
			current.WriteRune(char)
		} else if char == ' ' && !inQuotes {
			if current.Len() > 0 {
				paths = append(paths, current.String())
				current.Reset()
			}
		} else {
			current.WriteRune(char)
		}
	}
	if current.Len() > 0 {
		paths = append(paths, current.String())
	}
	return paths
}