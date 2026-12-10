package ui

import (
	"fmt"
	"os"
	"jinwoo-uploader/internal/config"
	"jinwoo-uploader/internal/history"

	"github.com/AlecAivazis/survey/v2"
	"github.com/fatih/color"
)

// askOne adalah wrapper untuk survey.AskOne yang mem-bypass go-colorable 
// dengan memaksa penggunaan os.Stdout asli, sehingga VT Processing bisa berjalan natif dan instan.
func askOne(p survey.Prompt, response interface{}, opts ...survey.AskOpt) error {
	opts = append(opts, survey.WithStdio(os.Stdin, os.Stdout, os.Stderr))
	return survey.AskOne(p, response, opts...)
}

// ShowMainMenu menampilkan menu awal aplikasi.
// Mengembalikan pilihan string dari pengguna.
func ShowMainMenu() string {
	color.Cyan("\n=============================================")
	color.HiCyan("   JINWOO UPLOADER TERMINAL - MAIN MENU")
	color.Cyan("=============================================\n")

	var result string
	prompt := &survey.Select{
		Message: Tosca("Silakan pilih operasi:"),
		Options: []string{"Mulai Upload File", "Lihat Histori Upload", "Kelola Provider", "Keluar"},
	}
	askOne(prompt, &result)
	return result
}

// ShowUploadHistory menampilkan riwayat upload dalam format tabel yang rapi
func ShowUploadHistory() {
	records, err := history.LoadHistory()
	if err != nil {
		fmt.Println(color.RedString("❌ Gagal memuat histori: %v", err))
		return
	}

	if len(records) == 0 {
		fmt.Println(color.HiYellowString("\n⚠ Belum ada riwayat unggahan. Mulai upload file pertama Anda!\n"))
		return
	}

	fmt.Printf("\n%s\n", HiCyan("╔══════════════════════════════════════════════════════════════════════════════════════════╗"))
	fmt.Printf("%s\n", HiCyan("║                           📋 RIWAYAT UNGGAHAN JINWOO UPLOADER                          ║"))
	fmt.Printf("%s\n\n", HiCyan("╚══════════════════════════════════════════════════════════════════════════════════════════╝"))

	// Kelompokkan berdasarkan timestamp dan nama file
	type uploadGroup struct {
		Timestamp string
		FileName  string
		FileSize  int64
		Results   []history.UploadRecord
	}

	var groups []uploadGroup
	var currentGroup *uploadGroup

	for i, rec := range records {
		if currentGroup == nil || rec.FileName != currentGroup.FileName || rec.Timestamp != currentGroup.Timestamp {
			if currentGroup != nil {
				groups = append(groups, *currentGroup)
			}
			currentGroup = &uploadGroup{
				Timestamp: rec.Timestamp,
				FileName:  rec.FileName,
				FileSize:  rec.FileSize,
			}
		}
		currentGroup.Results = append(currentGroup.Results, rec)
		if i == len(records)-1 {
			groups = append(groups, *currentGroup)
		}
	}

	for idx, group := range groups {
		sizeMB := float64(group.FileSize) / (1024 * 1024)
		fmt.Printf("%s  %s  │  %s (%.2f MB)\n",
			Cyan(fmt.Sprintf("#%d", idx+1)),
			color.HiWhiteString(group.Timestamp),
			Magenta(group.FileName),
			sizeMB,
		)
		for _, rec := range group.Results {
			if rec.Status == "berhasil" {
				fmt.Printf("   %s  %-14s → %s\n",
					Tosca("✓"),
					Tosca(rec.ProviderName),
					color.HiWhiteString(rec.ResultURL),
				)
			} else {
				fmt.Printf("   %s  %-14s → %s\n",
					color.RedString("✗"),
					color.RedString(rec.ProviderName),
					color.RedString(rec.ErrorMsg),
				)
			}
		}
		fmt.Println()
	}

	fmt.Printf("%s Total: %d catatan dari %d sesi upload\n\n",
		Cyan("📊"),
		len(records),
		len(groups),
	)
}

// ManageProvidersMenu menampilkan sub-menu interaktif untuk mengelola API Key provider.
func ManageProvidersMenu() {
	for {
		fmt.Println()
		var action string
		prompt := &survey.Select{
			Message: Tosca("=== Menu Manajemen Provider ==="),
			Options: []string{"Tambah/Edit Provider", "Hapus Provider", "Kembali"},
		}
		askOne(prompt, &action)

		switch action {
		case "Tambah/Edit Provider":
			var name, apiKey string
			askOne(&survey.Input{
				Message: HiCyan("Nama Provider (contoh: Pixeldrain, Doodstream):"),
			}, &name, survey.WithValidator(survey.Required))

			askOne(&survey.Input{
				Message: HiCyan("API Key:"),
			}, &apiKey, survey.WithValidator(survey.Required))

			if err := config.SetProvider(name, apiKey); err != nil {
				fmt.Println(color.RedString("❌ Gagal menyimpan konfigurasi: %v", err))
			} else {
				fmt.Println(Tosca(fmt.Sprintf("✓ Berhasil! API Key untuk provider '%s' telah disimpan.", name)))
			}

		case "Hapus Provider":
			cfg, err := config.LoadConfig()
			if err != nil {
				fmt.Println(color.RedString("❌ Gagal memuat konfigurasi: %v", err))
				continue
			}

			if len(cfg) == 0 {
				fmt.Println(color.HiYellowString("⚠ Belum ada provider yang tersimpan dalam sistem."))
				continue
			}

			var options []string
			for k := range cfg {
				options = append(options, k)
			}
			options = append(options, "Batal")

			var selected string
			askOne(&survey.Select{
				Message: HiCyan("Pilih Provider yang akan dihapus:"),
				Options: options,
			}, &selected)

			if selected != "Batal" {
				if err := config.DeleteProvider(selected); err != nil {
					fmt.Println(color.RedString("❌ Gagal menghapus: %v", err))
				} else {
					fmt.Println(Tosca(fmt.Sprintf("✓ Provider '%s' telah dihapus dari sistem.", selected)))
				}
			}

		case "Kembali", "":
			return
		}
	}
}
